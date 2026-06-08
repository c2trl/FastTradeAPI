package marketdatafeed

import (
	"bytes"
	"testing"
)

// BenchmarkReadFrame benchmarks SoupBinTCP frame parsing.
func BenchmarkReadFrame(b *testing.B) {
	frame := make([]byte, 2+1+100) // length(2) + type(1) + payload(100)
	frame[0] = 0x00
	frame[1] = 101
	frame[2] = PacketTypeSequencedData
	for i := 3; i < len(frame); i++ {
		frame[i] = byte(i)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		r := bytes.NewReader(frame)
		buf := make([]byte, 4096)
		_, err := ReadFrame(r, buf)
		if err != nil {
			b.Fatalf("ReadFrame: %v", err)
		}
	}
}

// BenchmarkReadFrameReuseBuf benchmarks with buffer reuse.
func BenchmarkReadFrameReuseBuf(b *testing.B) {
	frame := make([]byte, 2+1+100)
	frame[0] = 0x00
	frame[1] = 101
	frame[2] = PacketTypeSequencedData
	for i := 3; i < len(frame); i++ {
		frame[i] = byte(i)
	}

	buf := make([]byte, 4096)
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		r := bytes.NewReader(frame)
		_, err := ReadFrame(r, buf)
		if err != nil {
			b.Fatalf("ReadFrame: %v", err)
		}
	}
}

// BenchmarkItchDispatch benchmarks ITCH type-to-subject map lookup (zero-alloc).
func BenchmarkItchDispatch(b *testing.B) {
	typeByte := byte('T')
	var sink string

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		suffix, ok := itchSubjectMap[typeByte]
		if !ok {
			b.Fatal("unknown type")
		}
		sink = suffix
	}
	_ = sink
}

// BenchmarkFullPipeline benchmarks frame read + type dispatch.
func BenchmarkFullPipeline(b *testing.B) {
	frameData := make([]byte, 0, 10000)
	for j := 0; j < 100; j++ {
		f := make([]byte, 2+1+50)
		f[0] = 0x00
		f[1] = 51
		f[2] = PacketTypeSequencedData
		f[3] = 'T'
		for k := 4; k < len(f); k++ {
			f[k] = byte(k)
		}
		frameData = append(frameData, f...)
	}

	buf := make([]byte, 4096)
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		r := bytes.NewReader(frameData)
		for j := 0; j < 100; j++ {
			frame, err := ReadFrame(r, buf)
			if err != nil {
				b.Fatalf("ReadFrame: %v", err)
			}
			if len(frame.Payload) > 0 {
				typeByte := frame.Payload[0]
				_, ok := itchSubjectMap[typeByte]
				if !ok {
					// Skip unknown
				}
			}
		}
	}
}

// BenchmarkParseLoginAccepted benchmarks LoginAccepted parsing.
func BenchmarkParseLoginAccepted(b *testing.B) {
	payload := make([]byte, LoginAcceptedPayloadLen)
	copy(payload[:10], []byte("SET"))
	for i := 3; i < 10; i++ {
		payload[i] = ' '
	}
	for i := 10; i < 30; i++ {
		payload[i] = ' '
	}
	payload[10] = '1'

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := ParseLoginAccepted(payload)
		if err != nil {
			b.Fatalf("ParseLoginAccepted: %v", err)
		}
	}
}
