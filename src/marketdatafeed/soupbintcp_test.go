package marketdatafeed

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"
)

func TestParseLoginAccepted(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
		want    LoginAcceptedPayload
		wantErr bool
	}{
		{
			name:    "basic accepted",
			payload: loginAcceptedBytes("SET", 1),
			want:    LoginAcceptedPayload{Session: "SET", Sequence: 1},
		},
		{
			name:    "different session and seq",
			payload: loginAcceptedBytes("TEST", 12345),
			want:    LoginAcceptedPayload{Session: "TEST", Sequence: 12345},
		},
		{
			name:    "short payload",
			payload: []byte("short"),
			wantErr: true,
		},
		{
			name:    "empty payload",
			payload: nil,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseLoginAccepted(tt.payload)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.Session != tt.want.Session {
				t.Errorf("Session = %q, want %q", got.Session, tt.want.Session)
			}
			if got.Sequence != tt.want.Sequence {
				t.Errorf("Sequence = %d, want %d", got.Sequence, tt.want.Sequence)
			}
		})
	}
}

func loginAcceptedBytes(session string, seq int64) []byte {
	buf := make([]byte, LoginAcceptedPayloadLen)
	// Space-pad session to 10 chars
	copy(buf[:10], []byte(session))
	for i := len(session); i < 10; i++ {
		buf[i] = ' '
	}

	// Right-pad sequence to 20 chars with spaces
	seqStr := itoa(seq)
	copy(buf[10:], []byte(seqStr))
	for i := 10 + len(seqStr); i < 30; i++ {
		buf[i] = ' '
	}
	return buf
}

func TestMarshalLoginRequest(t *testing.T) {
	tests := []struct {
		name     string
		username string
		password string
		session  string
		seq      int64
		want     []byte
	}{
		{
			name:     "basic login request",
			username: "test",
			password: "secret",
			session:  "SET",
			seq:      1,
			want: buildLoginRequestPacket("test", "secret", "SET", 1),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := MarshalLoginRequest(tt.username, tt.password, tt.session, tt.seq)
			if !bytes.Equal(got, tt.want) {
				t.Fatalf("MarshalLoginRequest() = %v, want %v", got, tt.want)
			}
		})
	}
}

// buildLoginRequestPacket builds the expected wire format for a LoginRequest.
// Wire format: [2-byte big-endian length][1-byte type][payload].
// Payload: Username(6) + Password(10) + Session(10) + Sequence(20), ASCII space-padded.
func buildLoginRequestPacket(username, password, session string, seq int64) []byte {
	payload := make([]byte, 1+LoginRequestPayloadLen)
	// Space-fill entire payload
	for i := range payload {
		payload[i] = ' '
	}
	payload[0] = PacketTypeLoginRequest
	copy(payload[1:7], []byte(username))
	copy(payload[7:17], []byte(password))
	copy(payload[17:27], []byte(session))
	seqStr := itoa(seq)
	pad := 20 - len(seqStr)
	if pad < 0 {
		pad = 0
	}
	seqPadded := seqStr + strings.Repeat(" ", pad)
	copy(payload[27:47], []byte(seqPadded))

	totalLen := uint16(1 + LoginRequestPayloadLen) // type + payload
	frame := make([]byte, 2+totalLen)
	frame[0] = byte(totalLen >> 8)
	frame[1] = byte(totalLen)
	copy(frame[2:], payload)
	return frame
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func TestReadFrame(t *testing.T) {
	tests := []struct {
		name    string
		data    []byte
		want    Frame
		wantErr bool
	}{
		{
			name: "sequenced data packet",
			data: func() []byte {
				// Length = 14 (type + 13 payload bytes), type = 'S', payload = "ITCH message!"
				b := make([]byte, 2+14)
				binary.BigEndian.PutUint16(b[:2], 14)
				b[2] = PacketTypeSequencedData
				copy(b[3:], []byte("ITCH message!"))
				return b
			}(),
			want: Frame{Type: PacketTypeSequencedData, Payload: []byte("ITCH message!")},
		},
		{
			name: "server heartbeat (empty payload)",
			data: func() []byte {
				// Length = 1 (type only, no payload)
				b := make([]byte, 3)
				binary.BigEndian.PutUint16(b[:2], 1)
				b[2] = PacketTypeServerHeartbeat
				return b
			}(),
			want: Frame{Type: PacketTypeServerHeartbeat},
		},
		{
			name:    "short header (only 2 bytes)",
			data:    []byte{0x00},
			wantErr: true,
		},
		{
			name:    "truncated payload",
			data:    []byte{0x00, 0x05, 'S', 0x01, 0x02}, // says length=5 but only 2 payload bytes
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := bytes.NewReader(tt.data)
			buf := make([]byte, 4096)
			got, err := ReadFrame(r, buf)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.Type != tt.want.Type {
				t.Errorf("Type = %c, want %c", got.Type, tt.want.Type)
			}
			if !bytes.Equal(got.Payload, tt.want.Payload) {
				t.Errorf("Payload = %v, want %v", got.Payload, tt.want.Payload)
			}
		})
	}
}

func TestParseSequencedData(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
		want    []byte
	}{
		{name: "non-empty payload", payload: []byte{0x01, 0x02, 0x03}, want: []byte{0x01, 0x02, 0x03}},
		{name: "empty payload", payload: nil, want: nil},
		{name: "single byte", payload: []byte{'T'}, want: []byte{'T'}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ParseSequencedData(tt.payload)
			if !bytes.Equal(got, tt.want) {
				t.Errorf("ParseSequencedData() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFormatSeq(t *testing.T) {
	tests := []struct {
		name string
		seq  int64
		want string
	}{
		{name: "zero", seq: 0, want: "0" + strings.Repeat(" ", 19)},
		{name: "one", seq: 1, want: "1" + strings.Repeat(" ", 19)},
		{name: "large", seq: 999999999999, want: "999999999999" + strings.Repeat(" ", 8)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := formatSeq(tt.seq)
			if got != tt.want {
				t.Errorf("formatSeq(%d) = %q (len=%d), want %q (len=%d)", tt.seq, got, len(got), tt.want, len(tt.want))
			}
			if len(got) != 20 {
				t.Errorf("formatSeq(%d) len = %d, want 20", tt.seq, len(got))
			}
		})
	}
}

func TestParseInt64(t *testing.T) {
	tests := []struct {
		name string
		s    string
		want int64
	}{
		{name: "empty", s: "", want: 0},
		{name: "zero", s: "0", want: 0},
		{name: "positive", s: "12345", want: 12345},
		{name: "negative", s: "-42", want: -42},
		{name: "trailing garbage", s: "123abc", want: 123},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseInt64(tt.s)
			if got != tt.want {
				t.Errorf("parseInt64(%q) = %d, want %d", tt.s, got, tt.want)
			}
		})
	}
}

func TestFormatInt64_edge(t *testing.T) {
	tests := []struct {
		name string
		n    int64
		want string
	}{
		{name: "zero", n: 0, want: "0"},
		{name: "negative", n: -42, want: "-42"},
		{name: "large", n: 999999999999, want: "999999999999"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := formatInt64(tt.n)
			if got != tt.want {
				t.Errorf("formatInt64(%d) = %q, want %q", tt.n, got, tt.want)
			}
		})
	}
}

func TestFormatSeq_large(t *testing.T) {
	// Max int64 value, 19 digits.
	got := formatSeq(9223372036854775807)
	if len(got) != 20 {
		t.Errorf("formatSeq(large) len = %d, want 20", len(got))
	}
	if got[0] != '9' {
		t.Errorf("formatSeq(large) first char = %c, want '9'", got[0])
	}
	// Last char should be space (padded).
	if got[19] != ' ' {
		t.Errorf("formatSeq(large) last char = %c, want space", got[19])
	}
}

func TestReadFrame_shortBuffer(t *testing.T) {
	r := bytes.NewReader([]byte{0x00, 0x10, 'S', 0x01, 0x02, 0x03})
	buf := make([]byte, 2) // too small even for header
	_, err := ReadFrame(r, buf)
	if err == nil {
		t.Fatal("expected error for short buffer, got nil")
	}
}

func TestReadFrame_zeroLength(t *testing.T) {
	r := bytes.NewReader([]byte{0x00, 0x00}) // length = 0
	buf := make([]byte, 4096)
	_, err := ReadFrame(r, buf)
	if err == nil {
		t.Fatal("expected error for zero length, got nil")
	}
}

func TestParseLoginRejected(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
		want    string
		wantErr bool
	}{
		{
			name:    "unauthorized",
			payload: []byte{'A'},
			want:    "A",
		},
		{
			name:    "session invalid",
			payload: []byte{'S'},
			want:    "S",
		},
		{
			name:    "empty payload",
			payload: nil,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseLoginRejected(tt.payload)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("RejectCode = %q, want %q", got, tt.want)
			}
		})
	}
}
