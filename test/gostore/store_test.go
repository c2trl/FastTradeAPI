package gostore

import "testing"

// Same workload as C# MessageStoreAppendBench: 48-byte payloads,
// 64 messages per simulated TCP read, Signal once per batch.

const (
	payloadSize  = 48
	msgsPerBatch = 64
)

func newBenchStore() *Store {
	// 8 x 1 MiB ring, dense index pages
	return New(1<<20, 8, 4096, 64)
}

// per-message commit (granularity of current C# MessageStore)
func BenchmarkAppend_PerMessageCommit(b *testing.B) {
	s := newBenchStore()
	payload := make([]byte, payloadSize)
	payload[0] = 'A'
	b.ResetTimer()
	seq := uint32(1)
	for i := 0; i < b.N; i++ {
		s.AppendCommit(seq, payload)
		if seq%msgsPerBatch == 0 {
			s.Signal()
		}
		seq++
	}
}

// one commit per TCP read (the proposed Go design)
func BenchmarkAppend_BatchCommit(b *testing.B) {
	s := newBenchStore()
	payload := make([]byte, payloadSize)
	payload[0] = 'A'
	b.ResetTimer()
	seq := uint32(1)
	for i := 0; i < b.N; i++ {
		s.Append(seq, payload)
		if seq%msgsPerBatch == 0 {
			s.Commit()
			s.Signal()
		}
		seq++
	}
}
