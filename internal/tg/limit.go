package tg

import (
	"context"
	"io"
	"sync"
	"time"
)

// pacer caps a byte stream at rate bytes/s. Each caller reserves its bytes on
// a shared timeline and sleeps until its slot starts.
// shortcut: no burst allowance, so the cap is exact on average but a single
// big Write is released all at once; fine for 512 KiB parts.
type pacer struct {
	mu   sync.Mutex
	rate float64
	next time.Time
}

func (p *pacer) wait(ctx context.Context, n int) error {
	p.mu.Lock()
	now := time.Now()
	if p.next.Before(now) {
		p.next = now
	}
	at := p.next
	p.next = at.Add(time.Duration(float64(n) / p.rate * float64(time.Second)))
	p.mu.Unlock()
	if d := at.Sub(now); d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

type limitedReader struct {
	ctx context.Context
	r   io.Reader
	p   *pacer
}

func (l limitedReader) Read(b []byte) (int, error) {
	n, err := l.r.Read(b)
	if n > 0 {
		if werr := l.p.wait(l.ctx, n); werr != nil {
			return n, werr
		}
	}
	return n, err
}

type limitedWriter struct {
	ctx context.Context
	w   io.Writer
	p   *pacer
}

func (l limitedWriter) Write(b []byte) (int, error) {
	if err := l.p.wait(l.ctx, len(b)); err != nil {
		return 0, err
	}
	return l.w.Write(b)
}

type limited struct {
	Transport
	up, down *pacer
}

// Limit caps t at bytesPerSec for uploads and, separately, for downloads.
// bytesPerSec <= 0 returns t unchanged.
func Limit(t Transport, bytesPerSec int64) Transport {
	if bytesPerSec <= 0 {
		return t
	}
	r := float64(bytesPerSec)
	return &limited{Transport: t, up: &pacer{rate: r}, down: &pacer{rate: r}}
}

func (l *limited) UploadSegment(ctx context.Context, name string, r io.Reader, size int64, caption func() string) (Segment, error) {
	return l.Transport.UploadSegment(ctx, name, limitedReader{ctx, r, l.up}, size, caption)
}

func (l *limited) ReadRange(ctx context.Context, msgID int, off, n int64, w io.Writer) error {
	return l.Transport.ReadRange(ctx, msgID, off, n, limitedWriter{ctx, w, l.down})
}
