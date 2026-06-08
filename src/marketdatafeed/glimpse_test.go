package marketdatafeed

import (
	"net"
	"testing"
	"time"
)

// glimpseMockServer creates a mock server that sends tail data as a
// SequencedData packet on first timeout after login.
func glimpseMockServer(t *testing.T, tailData []byte) (*mockSoupServer, string) {
	s, addr := startMockSoup(t)
	s.onLogin = sendLoginAccepted
	var sentTail bool
	s.onFrame = func(conn net.Conn, _ byte, _ []byte) bool {
		if !sentTail && tailData != nil {
			sendSoupFrame(conn, PacketTypeSequencedData, tailData)
			sentTail = true
		}
		return true
	}
	return s, addr
}

func TestGlimpse_withEndMarker(t *testing.T) {
	// 'G' + 20-char ASCII sequence number (space-padded to 20).
	s, addr := glimpseMockServer(t, []byte("G1                   "))
	defer s.close()

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	seq, err := Glimpse([]string{addr}, "user", "pass")
	if err != nil {
		t.Fatalf("Glimpse() error: %v", err)
	}
	if seq != 1 {
		t.Errorf("seq = %d, want 1", seq)
	}
}

func TestGlimpse_largerSeq(t *testing.T) {
	s, addr := glimpseMockServer(t, []byte("G42                  "))
	defer s.close()

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	seq, err := Glimpse([]string{addr}, "user", "pass")
	if err != nil {
		t.Fatalf("Glimpse() error: %v", err)
	}
	if seq != 42 {
		t.Errorf("seq = %d, want 42", seq)
	}
}

func TestGlimpse_noEndMarker(t *testing.T) {
	s, addr := startMockSoup(t)
	s.onLogin = sendLoginAccepted
	s.onFrame = func(conn net.Conn, _ byte, _ []byte) bool {
		return false // Close after login
	}
	defer s.close()

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	seq, err := Glimpse([]string{addr}, "user", "pass")
	if err != nil {
		t.Fatalf("Glimpse() error: %v", err)
	}
	if seq != 1 {
		t.Errorf("seq = %d, want 1 (default for no marker)", seq)
	}
}

func TestGlimpse_loginRejected(t *testing.T) {
	s, addr := startMockSoup(t)
	s.onLogin = func(conn net.Conn) {
		sendSoupFrame(conn, PacketTypeLoginRejected, []byte("A"))
	}
	defer s.close()

	go s.acceptOnce()
	time.Sleep(5 * time.Millisecond)

	_, err := Glimpse([]string{addr}, "user", "pass")
	if err == nil {
		t.Fatal("expected error for login rejected, got nil")
	}
}
