// Package gostore is a ring-buffer message store in the shape the user sketched:
// preallocated chunks, preallocated dense entry pages, generation counter.
// Frame layout matches the C# MessageStore: [len u16 BE][seq u32 BE][payload].
package gostore

import (
	"encoding/binary"
	"sync/atomic"
)

const frameHeader = 6 // len(2) + seq(4)

type entry struct {
	off    uint32
	length uint16
	chunk  uint16
}

type Store struct {
	chunkSize int
	pageSize  int
	chunks    [][]byte
	pages     [][]entry
	gen       atomic.Uint64 // bumped when a chunk is lapped; 0 reserved as client sentinel
	committed atomic.Uint64 // highest committed seq
	wait      atomic.Pointer[chan struct{}]

	// writer-local state
	curChunk   int
	curOff     int
	pendingSeq uint64
}

func New(chunkSize, numChunks, pageSize, numPages int) *Store {
	s := &Store{
		chunkSize: chunkSize,
		pageSize:  pageSize,
		chunks:    make([][]byte, numChunks),
		pages:     make([][]entry, numPages),
	}
	s.gen.Store(1) // 0 is reserved as the client "unknown generation" sentinel
	for i := range s.chunks {
		s.chunks[i] = make([]byte, chunkSize)
	}
	for i := range s.pages {
		s.pages[i] = make([]entry, pageSize)
	}
	ch := make(chan struct{})
	s.wait.Store(&ch)
	return s
}

// append writes one frame and its index entry; does not publish.
func (s *Store) append(seq uint32, payload []byte) {
	frameLen := frameHeader + len(payload)
	if s.curOff+frameLen > s.chunkSize {
		s.curChunk++
		if s.curChunk == len(s.chunks) {
			s.curChunk = 0
		}
		s.curOff = 0
		s.gen.Add(1) // lapping: invalidate readers positioned in the overwritten chunk
	}

	buf := s.chunks[s.curChunk][s.curOff:]
	binary.BigEndian.PutUint16(buf, uint16(frameHeader-2+len(payload)))
	binary.BigEndian.PutUint32(buf[2:], seq)
	copy(buf[frameHeader:], payload)

	page := s.pages[(int(seq)/s.pageSize)%len(s.pages)]
	page[int(seq)%s.pageSize] = entry{off: uint32(s.curOff), length: uint16(frameLen), chunk: uint16(s.curChunk)}

	s.curOff += frameLen
	s.pendingSeq = uint64(seq)
}

// AppendCommit publishes after every message (C#-current granularity).
func (s *Store) AppendCommit(seq uint32, payload []byte) {
	s.append(seq, payload)
	s.committed.Store(uint64(seq))
}

// Append + Commit = once-per-TCP-read granularity.
func (s *Store) Append(seq uint32, payload []byte) { s.append(seq, payload) }

func (s *Store) Commit() { s.committed.Store(s.pendingSeq) }

// Signal wakes parked readers; equivalent of the C# TCS swap in MessageStore.Signal.
func (s *Store) Signal() {
	ch := make(chan struct{})
	old := s.wait.Swap(&ch)
	close(*old)
}
