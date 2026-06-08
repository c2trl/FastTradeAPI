package marketdatafeed

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestRun_glimpseThenMDF(t *testing.T) {
	msgChan := make(chan []byte, 100)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	mockJS := &mockJetStream{}
	var glimpseCalled, mdfCalled atomic.Int64

	err := Run(ctx, OrchestratorConfig{
		GlimpseEndpoints: []string{"glimpse:1"},
		MDFEndpoints:     []string{"mdf:1"},
		ReconnectDelay:   10 * time.Millisecond,
	}, msgChan, mockJS, "itch",
		func(endpoints []string, user, pass string) (int64, error) {
			glimpseCalled.Add(1)
			return 42, nil // seq=42
		},
		func(endpoints []string, seq int64, user, pass string, mc chan<- []byte, c context.Context) (int64, error) {
			mdfCalled.Add(1)
			// Send one message, then wait for context cancellation.
			mc <- []byte{'T', 0x01}
			<-c.Done()
			return 43, nil // lastSeq=43
		},
	)

	if err != nil && !errors.Is(err, context.Canceled) && err != context.DeadlineExceeded {
		t.Fatalf("Run() unexpected error: %v", err)
	}

	if glimpseCalled.Load() != 1 {
		t.Errorf("Glimpse called %d times, want 1", glimpseCalled.Load())
	}
	if mdfCalled.Load() != 1 {
		t.Errorf("MDF called %d times, want 1", mdfCalled.Load())
	}

	// Should have published the 'T' message.
	if mockJS.count() != 1 {
		t.Errorf("expected 1 published message, got %d", mockJS.count())
	}
}

func TestRun_glimpseEmptySnapshot(t *testing.T) {
	msgChan := make(chan []byte, 100)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	mockJS := &mockJetStream{}
	var glimpseCalled atomic.Int64

	err := Run(ctx, OrchestratorConfig{
		GlimpseEndpoints: []string{"glimpse:1"},
		MDFEndpoints:     []string{"mdf:1"},
		ReconnectDelay:   10 * time.Millisecond,
	}, msgChan, mockJS, "itch",
		func(endpoints []string, user, pass string) (int64, error) {
			glimpseCalled.Add(1)
			// Return seq=1 (empty snapshot) twice, then let ctx timeout.
			if glimpseCalled.Load() >= 3 {
				// Block until context done to let the test finish.
				<-ctx.Done()
				return 0, ctx.Err()
			}
			return 1, nil // empty snapshot
		},
		func(endpoints []string, seq int64, user, pass string, mc chan<- []byte, c context.Context) (int64, error) {
			t.Fatal("MDF should not be called for empty snapshot")
			return 0, nil
		},
	)

	if err != nil && !errors.Is(err, context.Canceled) && err != context.DeadlineExceeded {
		t.Fatalf("Run() unexpected error: %v", err)
	}

	if glimpseCalled.Load() < 2 {
		t.Errorf("Glimpse called %d times, want >= 2 for retry", glimpseCalled.Load())
	}
}

func TestRun_glimpseFails(t *testing.T) {
	msgChan := make(chan []byte, 100)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	mockJS := &mockJetStream{}
	var glimpseCalled atomic.Int64

	err := Run(ctx, OrchestratorConfig{
		GlimpseEndpoints: []string{"glimpse:1"},
		MDFEndpoints:     []string{"mdf:1"},
		ReconnectDelay:   10 * time.Millisecond,
	}, msgChan, mockJS, "itch",
		func(endpoints []string, user, pass string) (int64, error) {
			glimpseCalled.Add(1)
			if glimpseCalled.Load() >= 3 {
				<-ctx.Done()
				return 0, ctx.Err()
			}
			return 0, errors.New("glimpse failed")
		},
		func(endpoints []string, seq int64, user, pass string, mc chan<- []byte, c context.Context) (int64, error) {
			t.Fatal("MDF should not be called when Glimpse fails")
			return 0, nil
		},
	)

	if err != nil && !errors.Is(err, context.Canceled) && err != context.DeadlineExceeded {
		t.Fatalf("Run() unexpected error: %v", err)
	}

	if glimpseCalled.Load() < 2 {
		t.Errorf("Glimpse called %d times, want >= 2 for retry", glimpseCalled.Load())
	}
}

func TestRun_mdfAllEndpointsFail(t *testing.T) {
	msgChan := make(chan []byte, 100)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	mockJS := &mockJetStream{}
	var glimpseCalled atomic.Int64

	err := Run(ctx, OrchestratorConfig{
		GlimpseEndpoints: []string{"glimpse:1"},
		MDFEndpoints:     []string{"mdf:1"},
		ReconnectDelay:   10 * time.Millisecond,
	}, msgChan, mockJS, "itch",
		func(endpoints []string, user, pass string) (int64, error) {
			glimpseCalled.Add(1)
			if glimpseCalled.Load() >= 2 {
				<-ctx.Done()
				return 0, ctx.Err()
			}
			return 42, nil
		},
		func(endpoints []string, seq int64, user, pass string, mc chan<- []byte, c context.Context) (int64, error) {
			// All MDF endpoints fail to connect — return 0.
			return 0, errors.New("connection refused")
		},
	)

	if err != nil && !errors.Is(err, context.Canceled) && err != context.DeadlineExceeded {
		t.Fatalf("Run() unexpected error: %v", err)
	}

	if glimpseCalled.Load() < 2 {
		t.Errorf("expected re-glimpse after MDF failure, called %d times", glimpseCalled.Load())
	}
}
