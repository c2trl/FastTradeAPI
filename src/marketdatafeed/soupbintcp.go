package marketdatafeed

import (
	"encoding/binary"
	"io"
	"strings"
)

// SoupBinTCP packet type constants.
const (
	PacketTypeLoginRequest    byte = 'L' // 0x4C
	PacketTypeLoginAccepted   byte = 'A' // 0x41
	PacketTypeLoginRejected   byte = 'J' // 0x4A
	PacketTypeSequencedData   byte = 'S' // 0x53
	PacketTypeServerHeartbeat byte = 'H' // 0x48
	PacketTypeClientHeartbeat byte = 'R' // 0x52
	PacketTypeLogoutRequest   byte = 'O' // 0x4F
)

// Packet length constants (payload sizes).
const (
	LoginRequestPayloadLen  = 6 + 10 + 10 + 20 // username(6) + password(10) + session(10) + sequence(20)
	LoginAcceptedPayloadLen = 10 + 20           // session(10) + sequence(20)
	LoginRejectedPayloadLen = 1                 // reject code
	MinPacketLen            = 3                 // length(2) + type(1)
)

// Packet header sizes.
const (
	PacketHeaderLen = 2 + 1 // length(2) + type(1)
)

// ErrStop is a sentinel error that a PacketHandler can return to signal
// ReadLoop should stop without an error.
type ErrStop struct{}

func (e *ErrStop) Error() string { return "stop iteration" }

// MarshalLoginRequest builds a full SoupBinTCP LoginRequest packet.
// Wire format: [2-byte big-endian length][1-byte type][payload].
// Payload: Username(6) + Password(10) + Session(10) + Sequence(20), ASCII space-padded.
func MarshalLoginRequest(username, password, session string, seq int64) []byte {
	payload := make([]byte, 1+LoginRequestPayloadLen) // type byte + payload
	payload[0] = PacketTypeLoginRequest
	writePadded(payload[1:7], []byte(username), 6)
	writePadded(payload[7:17], []byte(password), 10)
	writePadded(payload[17:27], []byte(session), 10)
	writePadded(payload[27:47], []byte(formatSeq(seq)), 20)

	totalLen := uint16(1 + LoginRequestPayloadLen) // type + payload
	frame := make([]byte, 2+totalLen)
	binary.BigEndian.PutUint16(frame[0:2], totalLen)
	copy(frame[2:], payload)
	return frame
}

// writePadded copies src into dst, left-aligning and space-padding to width.
func writePadded(dst, src []byte, width int) {
	for i := range dst {
		dst[i] = ' '
	}
	copy(dst, src)
}

// formatSeq formats a sequence number as a right-padded 20-char ASCII field.
func formatSeq(seq int64) string {
	seqStr := formatInt64(seq)
	if len(seqStr) > 20 {
		seqStr = seqStr[:20]
	}
	return seqStr + strings.Repeat(" ", 20-len(seqStr))
}

// formatInt64 is a small helper to avoid strconv import in hot path.
func formatInt64(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := false
	if n < 0 {
		neg = true
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// LoginAcceptedPayload holds parsed LoginAccepted fields.
type LoginAcceptedPayload struct {
	Session  string
	Sequence int64
}

// ParseLoginAccepted parses a LoginAccepted packet payload.
// Payload: Session(10 ASCII) + Sequence Number(20 ASCII), space-padded.
func ParseLoginAccepted(payload []byte) (LoginAcceptedPayload, error) {
	if len(payload) < LoginAcceptedPayloadLen {
		return LoginAcceptedPayload{}, io.ErrUnexpectedEOF
	}
	session := strings.TrimRight(string(payload[:10]), " ")
	seqStr := strings.TrimSpace(string(payload[10:30]))
	seq := parseInt64(seqStr)
	return LoginAcceptedPayload{Session: session, Sequence: seq}, nil
}

// parseInt64 parses an int64 from an ASCII string (no dependencies on strconv).
func parseInt64(s string) int64 {
	if len(s) == 0 {
		return 0
	}
	neg := false
	start := 0
	if s[0] == '-' {
		neg = true
		start = 1
	}
	var n int64
	for i := start; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			break
		}
		n = n*10 + int64(c-'0')
	}
	if neg {
		n = -n
	}
	return n
}

// ParseLoginRejected parses a LoginRejected packet payload.
// Payload: Reject Code(1 ASCII).
func ParseLoginRejected(payload []byte) (string, error) {
	if len(payload) < 1 {
		return "", io.ErrUnexpectedEOF
	}
	return string(payload[:1]), nil
}

// ParseSequencedData extracts the ITCH payload from a SequencedData packet.
// Returns the payload after the type byte.
func ParseSequencedData(payload []byte) []byte {
	if len(payload) == 0 {
		return nil
	}
	return payload
}

// Frame represents a parsed SoupBinTCP frame.
type Frame struct {
	Type    byte
	Payload []byte
}

// ReadFrame reads one SoupBinTCP frame from a reader.
// Format: [2-byte big-endian length][1-byte type][N-byte payload].
// The length field counts bytes after itself (type + payload).
func ReadFrame(r io.Reader, buf []byte) (Frame, error) {
	if len(buf) < MinPacketLen {
		return Frame{}, io.ErrShortBuffer
	}

	// Read header: 2-byte length + 1-byte type
	header := buf[:3]
	if _, err := io.ReadFull(r, header); err != nil {
		return Frame{}, err
	}

	totalLen := int(binary.BigEndian.Uint16(header[:2]))
	if totalLen < 1 {
		return Frame{}, io.ErrUnexpectedEOF
	}

	packetType := header[2]
	payloadLen := totalLen - 1 // subtract the type byte

	if payloadLen > 0 {
		if len(buf) < totalLen {
			return Frame{}, io.ErrShortBuffer
		}
		payload := buf[:payloadLen]
		if _, err := io.ReadFull(r, payload); err != nil {
			return Frame{}, err
		}
		return Frame{Type: packetType, Payload: payload}, nil
	}

	return Frame{Type: packetType}, nil
}
