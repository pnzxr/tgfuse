package pool

import (
	"math"
	"sync/atomic"
	"time"

	"github.com/pnzxr/tgfuse/internal/tg"
)

// plateauIntervals is how many recover intervals a bot that stopped gaining
// speed stays where it is before it probes upward again, so one noisy
// reading cannot pin it low forever.
const plateauIntervals = 6

// bot is one transport plus its health, limit and speed. All fields except
// bytes are guarded by Pool.mu.
type bot struct {
	t   tg.Transport
	idx int

	dead     bool
	until    time.Time // not before this: throttled or backing off
	failures int       // consecutive network errors, for the backoff

	limit, max, inflight int // slots; a wide job takes several

	bytes     atomic.Int64 // credited by running jobs (Slot.Done)
	lastBytes int64
	lastT     time.Time
	speed     float64 // bytes/s, moving average

	// Recovery after FloodWait: +1 per healthy interval while saturated,
	// until the speed stops improving.
	noHalveUntil time.Time // floods before this belong to the same burst
	nextGrow     time.Time // zero: not recovering
	ivT          time.Time // start of the interval being measured
	ivBytes      int64
	sat          bool // inflight reached limit during the interval
	probing      bool // the last interval ran with a limit we just raised
	probeSpeed   float64
	plateau      time.Time // no growth before this
}

// sample folds the bytes credited since the last call into the moving
// average (a time-continuous EWMA, so uneven call spacing is fine).
func (b *bot) sample(now time.Time, tau time.Duration) {
	dt := now.Sub(b.lastT)
	if dt <= 0 {
		return
	}
	cur := b.bytes.Load()
	a := 1 - math.Exp(-dt.Seconds()/tau.Seconds())
	b.speed += a * (float64(cur-b.lastBytes)/dt.Seconds() - b.speed)
	b.lastT, b.lastBytes = now, cur
}

// flood reacts to a FloodWait of the given length: halve the limit (once per
// burst, since every request in flight hits the same flood) and, if park is
// set, take the bot out of rotation for the wait.
func (b *bot) flood(p *Pool, now time.Time, wait time.Duration, park bool) {
	if park {
		b.until = later(b.until, now.Add(wait))
	}
	if now.Before(b.noHalveUntil) {
		return
	}
	b.noHalveUntil = now.Add(max(wait, time.Second))
	b.limit = max(1, int(float64(b.limit)*p.opt.FloodFactor))

	healthy := later(b.until, now.Add(wait))
	b.nextGrow = healthy.Add(p.opt.RecoverEvery)
	// The bytes counter is read now, not at `healthy`; jobs finishing during
	// the park add a little, which only makes the first reading optimistic.
	b.ivT, b.ivBytes = healthy, b.bytes.Load()
	b.sat, b.probing, b.plateau = false, false, time.Time{}
}

// grow takes one recovery step if a full healthy interval has passed.
func (b *bot) grow(p *Pool, now time.Time) {
	if b.dead || b.nextGrow.IsZero() || now.Before(b.nextGrow) || now.Before(b.until) || now.Before(b.plateau) {
		return
	}
	cur := 0.0
	if dt := now.Sub(b.ivT); dt > 0 {
		cur = float64(b.bytes.Load()-b.ivBytes) / dt.Seconds()
	}
	saturated := b.sat
	b.ivT, b.ivBytes, b.sat = now, b.bytes.Load(), false
	b.nextGrow = now.Add(p.opt.RecoverEvery)
	switch {
	case !saturated: // idle: its speed says nothing about the limit
		b.probing = false
	case b.probing && cur < b.probeSpeed*p.opt.GrowGain: // last +1 bought nothing
		b.plateau = now.Add(plateauIntervals * p.opt.RecoverEvery)
		b.probing = false
	default:
		b.probeSpeed, b.probing = cur, true
		b.limit++
		if b.limit >= b.max {
			b.nextGrow = time.Time{}
		}
	}
}

// nextEvent is when the scheduler must look at this bot again on its own.
func (b *bot) nextEvent(now time.Time) time.Time {
	if b.dead {
		return time.Time{}
	}
	var t time.Time
	if now.Before(b.until) {
		t = b.until
	}
	if !b.nextGrow.IsZero() {
		t = earliest(t, later(later(b.nextGrow, b.until), b.plateau))
	}
	return t
}
