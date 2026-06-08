package marketdatafeed

import (
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"
)

// ConnWrapper wraps a net.Conn with last-known sequence number tracking.
type ConnWrapper struct {
	net.Conn
	lastSeq atomic.Int64
}

// NewConnWrapper wraps an existing net.Conn.
func NewConnWrapper(conn net.Conn) *ConnWrapper {
	return &ConnWrapper{Conn: conn}
}

// LastSeq returns the last known sequence number.
func (cw *ConnWrapper) LastSeq() int64 {
	return cw.lastSeq.Load()
}

// SetSeq atomically sets the last sequence number.
func (cw *ConnWrapper) SetSeq(seq int64) {
	cw.lastSeq.Store(seq)
}

// DialWithFailover attempts to connect to the first successful endpoint
// from an ordered list. Each endpoint is dialed with the given timeout.
func DialWithFailover(endpoints []string, timeout time.Duration) (*ConnWrapper, error) {
	var lastErr error
	for _, ep := range endpoints {
		conn, err := net.DialTimeout("tcp", ep, timeout)
		if err == nil {
			return NewConnWrapper(conn), nil
		}
		lastErr = err
	}
	return nil, fmt.Errorf("all endpoints failed: %w", lastErr)
}

// Ensure io.EOF is recognized (used in client.go ReadLoop).
var _ = io.EOF
