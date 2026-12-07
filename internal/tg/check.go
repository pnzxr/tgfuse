package tg

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"time"
)

// BotResult is the outcome of CheckBots for one bot; Err is the first failed step.
type BotResult struct {
	Err      error
	Upload   time.Duration
	Read     time.Duration
	Verified int64 // bytes read back and compared
}

// CheckBots proves every bot can upload, read and delete: each uploads its own
// small segment (several parts, partial last part), then reads back in part
// sized ranges the segment of the next bot in the ring (its own when alone),
// comparing every byte, then deletes its own segment.
func CheckBots(ctx context.Context, ts []Transport, partSize int64) []BotResult {
	res := make([]BotResult, len(ts))
	size := 3*partSize + partSize/2
	data := make([][]byte, len(ts))
	segs := make([]Segment, len(ts))
	ok := make([]bool, len(ts))

	for i, t := range ts {
		rng := rand.New(rand.NewPCG(uint64(i), 99))
		data[i] = make([]byte, size)
		for j := range data[i] {
			data[i][j] = byte(rng.UintN(256))
		}
		start := time.Now()
		seg, err := t.UploadSegment(ctx, fmt.Sprintf("tgfuse-check-%d.bin", i), bytes.NewReader(data[i]), size, nil)
		res[i].Upload = time.Since(start)
		switch {
		case err != nil:
			res[i].Err = fmt.Errorf("upload: %w", err)
		case seg.Size != size:
			res[i].Err = fmt.Errorf("upload: Telegram reports %d bytes, sent %d", seg.Size, size)
			segs[i], ok[i] = seg, true // still stored, still deleted below
		default:
			segs[i], ok[i] = seg, true
		}
	}

	for i, t := range ts {
		j := i
		for k := 1; k <= len(ts); k++ { // next bot whose upload worked
			if c := (i + k) % len(ts); ok[c] {
				j = c
				break
			}
		}
		if !ok[j] || res[i].Err != nil {
			continue
		}
		start := time.Now()
		for off := int64(0); off < size; off += partSize {
			n := min(partSize, size-off)
			var out bytes.Buffer
			if err := t.ReadRange(ctx, segs[j].MsgID, off, n, &out); err != nil {
				res[i].Err = fmt.Errorf("read bot %d's segment at %d: %w", j, off, err)
				break
			}
			if !bytes.Equal(out.Bytes(), data[j][off:off+n]) {
				res[i].Err = fmt.Errorf("read bot %d's segment at %d: bytes differ", j, off)
				break
			}
			res[i].Verified += n
		}
		res[i].Read = time.Since(start)
	}

	for i, t := range ts {
		if !ok[i] {
			continue
		}
		if err := t.DeleteMessages(ctx, []int{segs[i].MsgID}); err != nil && res[i].Err == nil {
			res[i].Err = fmt.Errorf("delete: %w", err)
		}
	}
	return res
}
