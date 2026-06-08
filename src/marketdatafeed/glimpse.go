package marketdatafeed

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// Glimpse connects to a Glimpse server, reads until the end-of-snapshot
// marker ('G'), and returns the last known sequence number.
// Returns seq=1 if no 'G' marker is found (empty snapshot).
func Glimpse(endpoints []string, user, pass string) (int64, error) {
	var seq int64 = 1

	client, err := NewClient(ClientOptions{
		Endpoints:   endpoints,
		Username:    user,
		Password:    pass,
		Session:     "SET",
		Sequence:    0,
		DialTimeout: 5 * time.Second,
	PacketHandler: func(payload []byte) error {
			if len(payload) > 0 && payload[0] == 'G' {
				// Extract sequence from bytes [1:21), or as much as available.
				end := 21
				if len(payload) < end {
					end = len(payload)
				}
				seqStr := strings.TrimRight(string(payload[1:end]), " ")
				n, err := strconv.ParseInt(seqStr, 10, 64)
				if err == nil {
					seq = n
				}
				return &ErrStop{} // Stop reading on end-of-snapshot
			}
			return nil // Ignore non-'G' packets during glimpse
		},
	})
	if err != nil {
		return 0, fmt.Errorf("glimpse: %w", err)
	}

	_, err = client.ReadLoop(context.Background())
	if err != nil && err != io.EOF {
		return 0, fmt.Errorf("glimpse read: %w", err)
	}

	return seq, nil
}

