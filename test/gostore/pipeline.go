package gostore

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
)

// End-to-end pipeline mirroring the C# PipelineBench:
// loopback TCP server streams SoupBinTCP frames → client read loop
// (parse + pooled-buffer views + ring store append, batch commit per read)
// → channel consumer (sums view lengths) + cursor fan-out reader (copies frames).
// 2M messages, 48-byte payloads, 64 KB reads, NoDelay both sides.

const (
	pipePayload   = 48
	pipeTotalMsgs = 2_000_000
	pipeChunkMsgs = 20_000
)

type view struct{ off, length uint16 }

type rental struct {
	buf   []byte
	views []view
}

var rentalPool = sync.Pool{New: func() any {
	return &rental{buf: make([]byte, 65536), views: make([]view, 0, 512)}
}}

func putRental(r *rental) {
	r.views = r.views[:0]
	rentalPool.Put(r)
}

func buildWire() (chunk, end []byte) {
	frame := 2 + 1 + pipePayload
	chunk = make([]byte, pipeChunkMsgs*frame)
	off := 0
	for i := 0; i < pipeChunkMsgs; i++ {
		binary.BigEndian.PutUint16(chunk[off:], uint16(1+pipePayload))
		chunk[off+2] = 'S'
		chunk[off+3] = 'A' // ITCH type byte; must not be 'G'
		off += frame
	}
	end = make([]byte, 2+22)
	binary.BigEndian.PutUint16(end, 22)
	end[2] = 'S'
	end[3] = 'G'
	copy(end[4:], fmt.Sprintf("%20d", pipeTotalMsgs+1))
	return
}

// RunPipeline pushes pipeTotalMsgs end to end; returns error on any count mismatch.
func RunPipeline() error {
	chunk, end := buildWire()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer ln.Close()

	serverErr := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		tc := c.(*net.TCPConn)
		tc.SetNoDelay(true)
		go io.Copy(io.Discard, c) // drain anything inbound
		for i := 0; i < pipeTotalMsgs/pipeChunkMsgs; i++ {
			if _, err := c.Write(chunk); err != nil {
				serverErr <- err
				return
			}
		}
		if _, err := c.Write(end); err != nil {
			serverErr <- err
			return
		}
		tc.CloseWrite()
		serverErr <- nil
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.(*net.TCPConn).SetNoDelay(true)

	// Ring sized so 2M x 54-byte frames (108 MB) never lap: 128 x 1 MiB.
	// Pages: 512 x 4096 entries >= 2M seqs. Reader skips gen validation because
	// no lapping can occur in this run.
	s := New(1<<20, 128, 4096, 512)

	ch := make(chan *rental, 1024)
	var consumed, cursorFrames int64
	var wg sync.WaitGroup

	wg.Add(1)
	go func() { // channel consumer — NATS stand-in
		defer wg.Done()
		var views, payloadBytes int64
		for r := range ch {
			for _, v := range r.views {
				payloadBytes += int64(v.length)
			}
			views += int64(len(r.views))
			putRental(r)
		}
		_ = payloadBytes
		consumed = views
	}()

	wg.Add(1)
	go func() { // cursor fan-out reader
		defer wg.Done()
		dest := make([]byte, 65536)
		destOff := 0
		readSeq := uint64(1)
		var frames int64
		for frames < pipeTotalMsgs {
			committed := s.committed.Load()
			if readSeq > committed {
				waitCh := s.wait.Load()
				if s.committed.Load() >= readSeq {
					continue // data landed between check and channel capture
				}
				<-*waitCh
				continue
			}
			for readSeq <= committed {
				page := s.pages[(int(readSeq)/s.pageSize)%len(s.pages)]
				e := page[int(readSeq)%s.pageSize]
				if destOff+int(e.length) > len(dest) {
					destOff = 0 // "flush" downstream write buffer
				}
				copy(dest[destOff:], s.chunks[e.chunk][e.off:e.off+uint32(e.length)])
				destOff += int(e.length)
				readSeq++
				frames++
			}
		}
		cursorFrames = frames
	}()

	// client read loop
	cur := rentalPool.Get().(*rental)
	leftover := 0
	seq := uint32(1)
	done := false
	for !done {
		n, err := conn.Read(cur.buf[leftover:])
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		total := leftover + n

		pos := 0
		for pos+2 <= total {
			plen := int(binary.BigEndian.Uint16(cur.buf[pos:]))
			if pos+2+plen > total {
				break
			}
			if plen > 1 && cur.buf[pos+2] == 'S' {
				if cur.buf[pos+3] != 'G' {
					cur.views = append(cur.views, view{off: uint16(pos + 3), length: uint16(plen - 1)})
					s.Append(seq, cur.buf[pos+3:pos+2+plen])
					seq++
				} else {
					done = true
				}
			}
			pos += 2 + plen
		}

		s.Commit() // once per TCP read (Go-optimal granularity)
		s.Signal()

		next := rentalPool.Get().(*rental)
		leftover = total - pos
		if leftover > 0 {
			copy(next.buf, cur.buf[pos:total])
		}
		if len(cur.views) > 0 {
			ch <- cur
		} else {
			putRental(cur)
		}
		cur = next
	}
	putRental(cur)
	close(ch)

	if err := <-serverErr; err != nil {
		return err
	}
	wg.Wait()

	if consumed != pipeTotalMsgs || cursorFrames != pipeTotalMsgs {
		return fmt.Errorf("count mismatch: consumer=%d cursor=%d", consumed, cursorFrames)
	}
	return nil
}
