package marketdatafeed

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

// PacketHandler is called for each SequencedData ('S') packet payload.
// Return ErrStop to signal ReadLoop to stop cleanly.
type PacketHandler func(payload []byte) error

// ClientOptions configures a SoupBinTCP client.
type ClientOptions struct {
	Endpoints     []string
	Username      string
	Password      string
	Session       string
	Sequence      int64
	PacketHandler PacketHandler
	DialTimeout   time.Duration
	// HeartbeatInterval is how often to send client heartbeats when idle.
	// Defaults to 1s if zero.
	HeartbeatInterval time.Duration
	// Buffer sizes.
	ReadBufSize int
}

// ClientState tracks the current client lifecycle.
type ClientState int32

const (
	ClientStateNew      ClientState = 0
	ClientStateConnected ClientState = 1
	ClientStateClosed   ClientState = 2
)

// Client implements a generic SoupBinTCP client.
// It handles:
//   - Connect + Login handshake
//   - Frame reading + type dispatch
//   - Server heartbeat (silent drop)
//   - Client heartbeat (sends 'R')
//   - Disconnect detection (EOF returns last seq)
//   - ErrStop sentinel for clean stop
type Client struct {
	opts           ClientOptions
	conn           *ConnWrapper
	packetCount    atomic.Int64
	state          atomic.Int32
	heartbeatStop  chan struct{}
	heartbeatWg    sync.WaitGroup
	readBufPool    *sync.Pool
}

// NewClient creates a new SoupBinTCP client, dials the first working endpoint,
// and performs the login handshake.
// Returns an error if all endpoints fail or login is rejected.
func NewClient(opts ClientOptions) (*Client, error) {
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = 5 * time.Second
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = 1 * time.Second
	}
	if opts.ReadBufSize <= 0 {
		opts.ReadBufSize = 65536
	}

	c := &Client{
		opts:          opts,
		heartbeatStop: make(chan struct{}),
		readBufPool: &sync.Pool{
			New: func() any {
				buf := make([]byte, opts.ReadBufSize)
				return &buf
			},
		},
	}

	// Dial with failover.
	conn, err := DialWithFailover(opts.Endpoints, opts.DialTimeout)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	c.conn = conn

	// Send LoginRequest.
	loginPacket := MarshalLoginRequest(opts.Username, opts.Password, opts.Session, opts.Sequence)
	if _, err := conn.Write(loginPacket); err != nil {
		conn.Close()
		return nil, fmt.Errorf("send login: %w", err)
	}

	// Read login response.
	buf := make([]byte, opts.ReadBufSize)
	frame, err := ReadFrame(conn, buf)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("read login response: %w", err)
	}

	switch frame.Type {
	case PacketTypeLoginAccepted:
		_, err := ParseLoginAccepted(frame.Payload)
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("parse login accepted: %w", err)
		}
	case PacketTypeLoginRejected:
		code, _ := ParseLoginRejected(frame.Payload)
		conn.Close()
		return nil, fmt.Errorf("login rejected: %s", code)
	default:
		conn.Close()
		return nil, fmt.Errorf("unexpected login response type: %c", frame.Type)
	}

	c.state.Store(int32(ClientStateConnected))
	return c, nil
}

// ReadLoop reads frames from the connection until ctx is cancelled, the
// connection drops, or PacketHandler returns ErrStop. Returns the last
// known sequence number.
func (c *Client) ReadLoop(ctx context.Context) (int64, error) {
	if c.state.Load() != int32(ClientStateConnected) {
		return 0, fmt.Errorf("client not connected")
	}

	// Start client heartbeat goroutine.
	c.startHeartbeat(ctx)

	defer func() {
		c.stopHeartbeat()
		c.state.Store(int32(ClientStateClosed))
	}()

	bufPtr := c.readBufPool.Get().(*[]byte)
	defer c.readBufPool.Put(bufPtr)
	buf := *bufPtr

	for {
		select {
		case <-ctx.Done():
			c.sendLogout()
			return c.conn.LastSeq(), ctx.Err()
		default:
		}

		frame, err := ReadFrame(c.conn, buf)
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return c.conn.LastSeq(), io.EOF
			}
			return c.conn.LastSeq(), err
		}

		switch frame.Type {
		case PacketTypeSequencedData:
			c.packetCount.Add(1)
			// Sequence = login seq + count of packets received this session.
			c.conn.SetSeq(c.opts.Sequence + c.packetCount.Load())
			if c.opts.PacketHandler != nil {
				if err := c.opts.PacketHandler(frame.Payload); err != nil {
					if _, ok := err.(*ErrStop); ok {
						return c.conn.LastSeq(), nil
					}
					return c.conn.LastSeq(), err
				}
			}
		case PacketTypeServerHeartbeat:
			// Silently drop.
			continue
		case PacketTypeLogoutRequest:
			return c.conn.LastSeq(), nil
		default:
			// Unknown type — log and continue.
			log.Printf("unknown packet type: %c (0x%02x)", frame.Type, frame.Type)
		}
	}
}

// startHeartbeat sends a client heartbeat ('R') every heartbeatInterval
// seconds since the last outgoing activity.
func (c *Client) startHeartbeat(ctx context.Context) {
	c.heartbeatWg.Add(1)
	go func() {
		defer c.heartbeatWg.Done()
		ticker := time.NewTicker(c.opts.HeartbeatInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-c.heartbeatStop:
				return
			case <-ticker.C:
				// Send client heartbeat 'R' — empty payload.
				frame := make([]byte, 3)
				binary.BigEndian.PutUint16(frame[:2], 1) // length = 1 (type byte only)
				frame[2] = PacketTypeClientHeartbeat
				if _, err := c.conn.Write(frame); err != nil {
					return
				}
			}
		}
	}()
}

// stopHeartbeat stops the heartbeat goroutine.
func (c *Client) stopHeartbeat() {
	close(c.heartbeatStop)
	c.heartbeatWg.Wait()
}

// sendLogout sends a LogoutRequest packet.
func (c *Client) sendLogout() {
	frame := make([]byte, 3)
	binary.BigEndian.PutUint16(frame[:2], 1) // length = 1 (type byte only)
	frame[2] = PacketTypeLogoutRequest
	c.conn.Write(frame)
}

// PacketCount returns the number of 'S' packets received.
func (c *Client) PacketCount() int64 {
	return c.packetCount.Load()
}

// Close closes the client connection.
func (c *Client) Close() error {
	c.stopHeartbeat()
	c.state.Store(int32(ClientStateClosed))
	return c.conn.Close()
}
