package tg

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestPacerCapsRate(t *testing.T) {
	p := &pacer{rate: 1 << 20} // 1 MiB/s
	start := time.Now()
	for i := 0; i < 4; i++ { // 4 x 128 KiB = 0.5 MiB -> last slot starts at ~0.375 s
		if err := p.wait(context.Background(), 128<<10); err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d < 300*time.Millisecond {
		t.Fatalf("not paced: %v", d)
	}
}

func TestLimitedWriterCancel(t *testing.T) {
	p := &pacer{rate: 1}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	w := limitedWriter{ctx, &bytes.Buffer{}, p}
	_, _ = w.Write([]byte("x")) // reserves 1 s
	if _, err := w.Write([]byte("y")); err == nil {
		t.Fatal("expected ctx error")
	}
}
