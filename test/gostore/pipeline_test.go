package gostore

import (
	"testing"
	"time"
)

// Run with: go test -bench Pipeline -benchtime=1x -count=3
func BenchmarkPipeline(b *testing.B) {
	for i := 0; i < b.N; i++ {
		start := time.Now()
		if err := RunPipeline(); err != nil {
			b.Fatal(err)
		}
		el := time.Since(start)
		b.ReportMetric(float64(el.Nanoseconds())/pipeTotalMsgs, "ns/msg")
		b.ReportMetric(pipeTotalMsgs/el.Seconds(), "msgs/s")
	}
}
