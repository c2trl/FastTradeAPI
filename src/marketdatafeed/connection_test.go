package marketdatafeed

import (
	"net"
	"sync"
	"testing"
	"time"
)

func startListener(t *testing.T) (net.Listener, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start listener: %v", err)
	}
	return l, l.Addr().String()
}

func acceptOnce(t *testing.T, l net.Listener) {
	t.Helper()
	conn, err := l.Accept()
	if err == nil && conn != nil {
		conn.Close()
	}
}

func TestDialWithFailover_connect(t *testing.T) {
	l, addr := startListener(t)
	defer l.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		acceptOnce(t, l)
	}()

	c, err := DialWithFailover([]string{addr}, 2*time.Second)
	if err != nil {
		t.Fatalf("DialWithFailover() returned error: %v", err)
	}
	if c == nil {
		t.Fatal("DialWithFailover() returned nil connection")
	}
	c.Close()
	wg.Wait()
}

func TestDialWithFailover_failover(t *testing.T) {
	l, addr := startListener(t)
	defer l.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		acceptOnce(t, l)
	}()

	// First endpoint doesn't exist, second should succeed.
	c, err := DialWithFailover([]string{"127.0.0.1:19999", addr}, 1*time.Second)
	if err != nil {
		t.Fatalf("DialWithFailover() should have failed over: %v", err)
	}
	if c == nil {
		t.Fatal("DialWithFailover() returned nil connection after failover")
	}
	c.Close()
	wg.Wait()
}

func TestDialWithFailover_allDown(t *testing.T) {
	_, err := DialWithFailover([]string{"127.0.0.1:19999", "127.0.0.1:19998"}, 500*time.Millisecond)
	if err == nil {
		t.Fatal("expected error for all endpoints down, got nil")
	}
}

func TestConnWrapper_seq(t *testing.T) {
	cw := NewConnWrapper(nil) // nil conn is fine for seq tracking test
	if got := cw.LastSeq(); got != 0 {
		t.Errorf("initial seq = %d, want 0", got)
	}
	cw.SetSeq(42)
	if got := cw.LastSeq(); got != 42 {
		t.Errorf("after SetSeq(42) = %d, want 42", got)
	}
}
