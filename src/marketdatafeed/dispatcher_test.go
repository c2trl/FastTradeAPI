package marketdatafeed

import (
	"context"
	"sync"
	"testing"
)

// mockJetStream is a thread-safe in-memory mock for JetStreamClient.
type mockJetStream struct {
	mu       sync.Mutex
	messages []struct {
		subject string
		data    []byte
	}
}

func (m *mockJetStream) Publish(subject string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Copy data to avoid aliasing.
	cp := make([]byte, len(data))
	copy(cp, data)
	m.messages = append(m.messages, struct {
		subject string
		data    []byte
	}{subject, cp})
	return nil
}

func (m *mockJetStream) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.messages)
}

func (m *mockJetStream) get(i int) (string, []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if i >= len(m.messages) {
		return "", nil
	}
	return m.messages[i].subject, m.messages[i].data
}

func TestItchSubjectMap(t *testing.T) {
	tests := []struct {
		typeByte byte
		want     string
		known    bool
	}{
		{'T', ".T", true},
		{'R', ".R", true},
		{'G', ".G", true},
		{'?', "", false},
	}

	for _, tt := range tests {
		suffix, ok := itchSubjectMap[tt.typeByte]
		if ok != tt.known {
			t.Errorf("itchSubjectMap[%c] exists = %v, want %v", tt.typeByte, ok, tt.known)
		}
		if ok && suffix != tt.want {
			t.Errorf("itchSubjectMap[%c] = %q, want %q", tt.typeByte, suffix, tt.want)
		}
	}
}

func TestItchSubjectMap_allKnown(t *testing.T) {
	expected := []byte{'T', 'R', 'e', 'm', 'M', 'L', 'k', 'S', 'O', 'l', 'b',
		'Z', 'i', 'I', 'f', 'J', 'g', 'Q', 'h', 'G'}
	for _, b := range expected {
		if _, ok := itchSubjectMap[b]; !ok {
			t.Errorf("missing ITCH type: %c (0x%02x)", b, b)
		}
	}
}

func TestPublishITCH_subjectConstruction(t *testing.T) {
	mock := &mockJetStream{}
	msgChan := make(chan []byte, 10)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		PublishITCH(ctx, msgChan, mock, "itch-marketdata")
		close(done)
	}()

	// 'T' (secondsTime), 'R' (orderBookDirectory), 0x00 (unknown)
	msgChan <- []byte{'T', 0x01}
	msgChan <- []byte{'R', 0x02}
	msgChan <- []byte{0x00, 0x03} // unknown — should be skipped

	close(msgChan)
	<-done
	cancel()

	if mock.count() != 2 {
		t.Fatalf("expected 2 published messages, got %d", mock.count())
	}

	sub, data := mock.get(0)
	if sub != "itch-marketdata.T" {
		t.Errorf("message 0 subject = %q, want 'itch-marketdata.T'", sub)
	}
	if data[0] != 'T' {
		t.Errorf("message 0 data[0] = %c, want 'T'", data[0])
	}

	sub, data = mock.get(1)
	if sub != "itch-marketdata.R" {
		t.Errorf("message 1 subject = %q, want 'itch-marketdata.R'", sub)
	}
	if data[0] != 'R' {
		t.Errorf("message 1 data[0] = %c, want 'R'", data[0])
	}
}

func TestPublishITCH_emptyPayload(t *testing.T) {
	mock := &mockJetStream{}
	msgChan := make(chan []byte, 10)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		PublishITCH(ctx, msgChan, mock, "stream")
		close(done)
	}()

	// Empty payload should be skipped.
	msgChan <- []byte{}
	close(msgChan)
	<-done
	cancel()

	if mock.count() != 0 {
		t.Errorf("expected 0 published messages for empty payload, got %d", mock.count())
	}
}
