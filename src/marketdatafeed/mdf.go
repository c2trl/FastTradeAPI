package marketdatafeed

import (
	"context"
	"fmt"
	"time"
)

// MDF connects to a Market Data Feed server at the given sequence number,
// and forwards every 'S' SequencedData payload to msgChan.
// Returns the last known sequence number on disconnect.
func MDF(endpoints []string, seq int64, user, pass string, msgChan chan<- []byte, ctx context.Context) (int64, error) {
	client, err := NewClient(ClientOptions{
		Endpoints:   endpoints,
		Username:    user,
		Password:    pass,
		Session:     "SET",
		Sequence:    seq,
		DialTimeout: 5 * time.Second,
		PacketHandler: func(payload []byte) error {
			// Copy payload — ReadLoop reuses buffer, so channel send must not alias it.
			cpy := make([]byte, len(payload))
			copy(cpy, payload)
			select {
			case msgChan <- cpy:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	if err != nil {
		return 0, fmt.Errorf("mdf dial: %w", err)
	}

	lastSeq, err := client.ReadLoop(ctx)
	if err != nil && err != context.Canceled && err != context.DeadlineExceeded {
		return lastSeq, fmt.Errorf("mdf read: %w", err)
	}

	return lastSeq, nil
}
