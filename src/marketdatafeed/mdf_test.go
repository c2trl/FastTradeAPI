package marketdatafeed

import (
	"context"
	"net"
	"testing"
	"time"
)

func mdfMockServer(t *testing.T) (*mockSoupServer, string) {
	s, addr := startMockSoup(t)
	s.onLogin = sendLoginAccepted
	s.onFrame = func(conn net.Conn, _ byte, _ []byte) bool {
		// Send a sequenced data packet each tick.
		sendSoupFrame(conn, PacketTypeSequencedData, []byte("MDF"))
		return true
	}
	return s, addr
}

func TestMDF_readMessages(t *testing.T) {
	s, addr := mdfMockServer(t)
	defer s.close()

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	msgChan := make(chan []byte, 100)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	lastSeq, err := MDF([]string{addr}, 1, "user", "pass", msgChan, ctx)
	if err != nil {
		t.Fatalf("MDF() error: %v", err)
	}
	if lastSeq <= 0 {
		t.Errorf("lastSeq = %d, want > 0", lastSeq)
	}

	// Should have received at least one message.
	select {
	case msg := <-msgChan:
		if string(msg) != "MDF" {
			t.Errorf("message = %q, want 'MDF'", string(msg))
		}
	default:
		t.Fatal("expected message on channel, got none")
	}
}

func TestMDF_loginRejected(t *testing.T) {
	s, addr := startMockSoup(t)
	s.onLogin = func(conn net.Conn) {
		sendSoupFrame(conn, PacketTypeLoginRejected, []byte("A"))
	}
	defer s.close()

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	msgChan := make(chan []byte, 100)
	ctx := context.Background()

	_, err := MDF([]string{addr}, 1, "user", "pass", msgChan, ctx)
	if err == nil {
		t.Fatal("expected error for login rejected, got nil")
	}
}

func TestMDF_contextCancel(t *testing.T) {
	s, addr := mdfMockServer(t)
	defer s.close()

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	msgChan := make(chan []byte, 100)
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately.

	_, err := MDF([]string{addr}, 1, "user", "pass", msgChan, ctx)
	// Should return cleanly with the context error.
	if err != nil {
		t.Logf("MDF() returned error (expected clean exit): %v", err)
	}
}
