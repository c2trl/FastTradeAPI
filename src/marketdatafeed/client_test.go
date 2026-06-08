package marketdatafeed

import (
	"context"
	"encoding/binary"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// mockSoupServer simulates a SoupBinTCP server for testing.
type mockSoupServer struct {
	t       *testing.T
	ln      net.Listener
	onLogin func(conn net.Conn)
	onFrame func(conn net.Conn, frameType byte, payload []byte) bool // return false to stop
}

func startMockSoup(t *testing.T) (*mockSoupServer, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return &mockSoupServer{t: t, ln: ln}, ln.Addr().String()
}

func (s *mockSoupServer) close() { s.ln.Close() }

// acceptOnce accepts one connection, runs login callback, then runs onFrame in a loop.
func (s *mockSoupServer) acceptOnce() {
	conn, err := s.ln.Accept()
	if err != nil {
		return
	}
	defer conn.Close()

	buf := make([]byte, 4096)

	// Read LoginRequest.
	frame, err := ReadFrame(conn, buf)
	if err != nil {
		return
	}
	if frame.Type == PacketTypeLoginRequest && s.onLogin != nil {
		s.onLogin(conn)
	}

	// Process frames with short read deadline for non-blocking sends.
	conn.SetReadDeadline(time.Now().Add(5 * time.Millisecond))
	for {
		frame, err := ReadFrame(conn, buf)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				if s.onFrame != nil {
					if !s.onFrame(conn, 0, nil) {
						return
					}
				}
				conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
				continue
			}
			return
		}
		if s.onFrame != nil {
			if !s.onFrame(conn, frame.Type, frame.Payload) {
				return
			}
		}
		conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	}
}

// sendSoupFrame writes a SoupBinTCP frame to conn.
func sendSoupFrame(conn net.Conn, typeByte byte, payload []byte) {
	totalLen := uint16(1 + len(payload))
	frame := make([]byte, 2+totalLen)
	binary.BigEndian.PutUint16(frame[:2], totalLen)
	frame[2] = typeByte
	copy(frame[3:], payload)
	conn.Write(frame)
}

// sendLoginAccepted sends a LoginAccepted frame.
func sendLoginAccepted(conn net.Conn) {
	payload := make([]byte, LoginAcceptedPayloadLen)
	copy(payload[:10], []byte("SET"))
	for i := 3; i < 10; i++ {
		payload[i] = ' '
	}
	seqStr := "1" + "                    "[:19]
	copy(payload[10:], []byte(seqStr))
	sendSoupFrame(conn, PacketTypeLoginAccepted, payload)
}

func makeClientOpts(addr string, handler PacketHandler) ClientOptions {
	return ClientOptions{
		Endpoints:     []string{addr},
		Username:      "test",
		Password:      "secret",
		Session:       "SET",
		Sequence:      0,
		PacketHandler: handler,
		DialTimeout:   2 * time.Second,
	}
}

func TestClient_loginAndRead(t *testing.T) {
	s, addr := startMockSoup(t)
	defer s.close()

	s.onLogin = sendLoginAccepted
	s.onFrame = func(conn net.Conn, _ byte, _ []byte) bool {
		// No incoming data to process, send SequencedData.
		sendSoupFrame(conn, PacketTypeSequencedData, []byte("ITCH"))
		return true
	}

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	client, err := NewClient(makeClientOpts(addr, func([]byte) error { return nil }))
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	_, err = client.ReadLoop(ctx)
	if err != context.DeadlineExceeded {
		t.Fatalf("ReadLoop() expected DeadlineExceeded, got: %v", err)
	}

	if client.PacketCount() == 0 {
		t.Fatal("expected at least one packet, got 0")
	}
}

func TestClient_loginRejected(t *testing.T) {
	s, addr := startMockSoup(t)
	defer s.close()

	s.onLogin = func(conn net.Conn) {
		sendSoupFrame(conn, PacketTypeLoginRejected, []byte("A"))
	}
	s.onFrame = func(conn net.Conn, _ byte, _ []byte) bool { return true }

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	_, err := NewClient(makeClientOpts(addr, func([]byte) error { return nil }))
	if err == nil {
		t.Fatal("expected login rejected error, got nil")
	}
}

func TestClient_serverHeartbeat(t *testing.T) {
	s, addr := startMockSoup(t)
	defer s.close()

	s.onLogin = sendLoginAccepted
	s.onFrame = func(conn net.Conn, _ byte, _ []byte) bool {
		sendSoupFrame(conn, PacketTypeServerHeartbeat, nil)
		return true
	}

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	var packetCount atomic.Int64
	client, err := NewClient(makeClientOpts(addr, func([]byte) error {
		packetCount.Add(1)
		return nil
	}))
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err = client.ReadLoop(ctx)
	if err != context.DeadlineExceeded {
		t.Fatalf("ReadLoop() expected DeadlineExceeded, got: %v", err)
	}

	// Should not have called handler for heartbeats — only 'S' packets trigger it.
	if packetCount.Load() != 0 {
		t.Fatalf("expected 0 S packets for heartbeat-only server, got %d", packetCount.Load())
	}
}

func TestClient_errStop(t *testing.T) {
	s, addr := startMockSoup(t)
	defer s.close()

	s.onLogin = sendLoginAccepted
	s.onFrame = func(conn net.Conn, _ byte, _ []byte) bool {
		// Send one S packet then stop.
		sendSoupFrame(conn, PacketTypeSequencedData, []byte("DATA"))
		return false
	}

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	client, err := NewClient(makeClientOpts(addr, func([]byte) error {
		return &ErrStop{}
	}))
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}

	ctx := context.Background()
	seq, err := client.ReadLoop(ctx)
	if err != nil {
		t.Fatalf("ReadLoop() expected nil (ErrStop), got: %v", err)
	}
	if seq != 1 {
		t.Fatalf("expected seq=1 after first packet, got %d", seq)
	}
}

func TestClient_contextCancel(t *testing.T) {
	s, addr := startMockSoup(t)
	defer s.close()

	s.onLogin = sendLoginAccepted
	s.onFrame = func(conn net.Conn, _ byte, _ []byte) bool { return true }

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	client, err := NewClient(makeClientOpts(addr, func([]byte) error { return nil }))
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately.

	_, err = client.ReadLoop(ctx)
	if err == nil {
		t.Fatal("ReadLoop() expected error from cancelled context, got nil")
	}
}

func TestClient_disconnect(t *testing.T) {
	s, addr := startMockSoup(t)
	defer s.close()

	s.onLogin = sendLoginAccepted
	s.onFrame = func(conn net.Conn, _ byte, _ []byte) bool { return true }

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	client, err := NewClient(makeClientOpts(addr, func([]byte) error { return nil }))
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}

	// Close the underlying connection to simulate disconnect.
	client.conn.Close()

	ctx := context.Background()
	_, err = client.ReadLoop(ctx)
	if err == nil {
		t.Fatal("ReadLoop() expected error on disconnected conn, got nil")
	}
}

func TestErrStop(t *testing.T) {
	e := &ErrStop{}
	if e.Error() != "stop iteration" {
		t.Errorf("ErrStop.Error() = %q, want 'stop iteration'", e.Error())
	}
}

func TestClient_loginUnexpectedResponse(t *testing.T) {
	s, addr := startMockSoup(t)
	defer s.close()

	s.onLogin = func(conn net.Conn) {
		// Send SequencedData instead of LoginAccepted — unexpected.
		sendSoupFrame(conn, PacketTypeSequencedData, []byte("bad"))
	}

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	_, err := NewClient(makeClientOpts(addr, func([]byte) error { return nil }))
	if err == nil {
		t.Fatal("expected error for unexpected login response, got nil")
	}
}

func TestClient_close(t *testing.T) {
	s, addr := startMockSoup(t)
	defer s.close()

	s.onLogin = sendLoginAccepted
	s.onFrame = func(conn net.Conn, _ byte, _ []byte) bool { return true }

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	client, err := NewClient(makeClientOpts(addr, func([]byte) error { return nil }))
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("Close() error: %v", err)
	}
}
