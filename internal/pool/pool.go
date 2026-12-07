// Package pool schedules jobs over several bots. Idle bots take the next job
// by priority (playback > upload > background); a job whose bot is throttled
// or dead goes back to the queue for another bot. Each bot has an in-flight
// limit that halves on FloodWait and recovers slowly (adapt.go).
package pool

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/tg"
)

// Class is a job's priority; a lower value runs first. There is no aging:
// background work waits as long as playback or uploads keep every bot busy.
type Class int

const (
	Playback Class = iota
	Upload
	Background
	numClasses
)

var (
	ErrNoBots = errors.New("pool: no usable bots")
	ErrClosed = errors.New("pool: closed")
)

// Slot is what a running job gets: the bot to talk to and a way to credit
// bytes to that bot's speed while it runs.
type Slot struct {
	T   tg.Transport
	Bot int
	add func(int64)
}

// Done credits n transferred bytes to the bot's speed average.
func (s Slot) Done(n int64) {
	if s.add != nil {
		s.add(n)
	}
}

// Job is one unit of work. Run may be called several times (on another bot
// after a failure), so it must start from scratch each time: fresh reader,
// fresh hash, fresh writer.
type Job struct {
	Class Class
	// Wide jobs (an upload, which runs many parts at once) take most of a
	// bot's slots and pass that count on through tg.WithThreads; the rest
	// stays free for playback reads.
	Wide bool
	// Avoid lists bots this job should not run on (a hedged request goes to
	// another bot than the first try). It is ignored if it would exclude every
	// live bot.
	Avoid []int
	// Run must return soon after ctx is done.
	Run func(ctx context.Context, s Slot) error
}

type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// Permanent marks an error that another try cannot fix, so it is returned to
// the caller. Missing segments and bad ranges are permanent already.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanent{err}
}

func isPermanent(err error) bool {
	var p permanent
	return errors.As(err, &p) || errors.Is(err, tg.ErrNotFound) || errors.Is(err, tg.ErrBadRange)
}

// Options are code-level knobs, never config. Zero values mean the constants
// in internal/config/defaults.go.
type Options struct {
	MaxInflight  int // per-bot ceiling; default Conns*Inflight
	MaxJobs      int // jobs queued or running at once, per class; Do blocks beyond it
	FloodFactor  float64
	RecoverEvery time.Duration
	GrowGain     float64
	SpeedTau     time.Duration
	BackoffBase  time.Duration
	BackoffMax   time.Duration
	MaxAttempts  int
}

func (o *Options) fill(bots int) {
	if o.MaxInflight < 1 {
		o.MaxInflight = config.DefaultConnsPerBot * config.DefaultInflightPerConn
	}
	if o.MaxJobs < 1 {
		o.MaxJobs = 2 * bots * o.MaxInflight
	}
	if o.FloodFactor <= 0 || o.FloodFactor >= 1 {
		o.FloodFactor = config.DefaultFloodWaitBackoff
	}
	if o.RecoverEvery <= 0 {
		o.RecoverEvery = config.DefaultRecoverEvery
	}
	if o.GrowGain <= 0 {
		o.GrowGain = config.DefaultGrowGain
	}
	if o.SpeedTau <= 0 {
		o.SpeedTau = config.DefaultSpeedTau
	}
	if o.BackoffBase <= 0 {
		o.BackoffBase = config.DefaultBackoffBase
	}
	if o.BackoffMax <= 0 {
		o.BackoffMax = config.DefaultBackoffMax
	}
	if o.MaxAttempts < 1 {
		o.MaxAttempts = config.DefaultMaxAttempts
	}
}

type task struct {
	ctx      context.Context
	job      Job
	attempts int
	done     chan error // buffered: the pool never blocks on a gone caller
}

// Pool is safe for concurrent use.
type Pool struct {
	opt Options

	mu   sync.Mutex // guards bots' fields, q and closed
	bots []*bot
	q    [numClasses][]*task

	closed   bool
	wake     chan struct{}
	stop     chan struct{}
	loopDone chan struct{}
	sem      [numClasses]chan struct{} // MaxJobs tokens per class, so playback never waits behind background callers
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup // running attempts
	once     sync.Once
}

// New starts a pool over ts, one entry per configured bot. A nil entry is a
// bot that failed to log in: it starts dead and only keeps the numbering.
// The pool does not own the transports; the caller closes them after Close.
func New(ts []tg.Transport, o Options) (*Pool, error) {
	o.fill(len(ts))
	p := &Pool{
		opt: o, wake: make(chan struct{}, 1), stop: make(chan struct{}),
		loopDone: make(chan struct{}),
	}
	for c := range p.sem {
		p.sem[c] = make(chan struct{}, o.MaxJobs)
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	for i, t := range ts {
		b := &bot{t: t, idx: i, limit: o.MaxInflight, max: o.MaxInflight, dead: t == nil, lastT: time.Now()}
		p.bots = append(p.bots, b)
	}
	if p.alive() == 0 {
		p.cancel()
		return nil, ErrNoBots
	}
	go p.loop()
	return p, nil
}

func (p *Pool) kick() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// alive counts bots that are not dead (throttled ones count). Caller holds mu or is New.
func (p *Pool) alive() int {
	n := 0
	for _, b := range p.bots {
		if !b.dead {
			n++
		}
	}
	return n
}

// Alive is the number of bots that are not dead: how many uploads can run side by side.
func (p *Pool) Alive() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.alive()
}

// Slots is the sum of the in-flight ceilings of live bots: how many small jobs are worth submitting at once.
func (p *Pool) Slots() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.alive() * p.opt.MaxInflight
}

// Do queues j, waits for it to finish and returns its error. At most MaxJobs
// jobs per class are queued or running; further callers wait here, so memory
// stays bounded. Nothing of j runs any more once Do has returned.
func (p *Pool) Do(ctx context.Context, j Job) error {
	if j.Class < 0 || j.Class >= numClasses || j.Run == nil {
		return errors.New("pool: bad job")
	}
	sem := p.sem[j.Class]
	select {
	case sem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-p.stop:
		return ErrClosed
	}
	defer func() { <-sem }()

	t := &task{ctx: ctx, job: j, done: make(chan error, 1)}
	p.mu.Lock()
	switch {
	case p.closed:
		p.mu.Unlock()
		return ErrClosed
	case p.alive() == 0:
		p.mu.Unlock()
		return ErrNoBots
	}
	p.q[j.Class] = append(p.q[j.Class], t)
	p.mu.Unlock()
	p.kick()
	stop := context.AfterFunc(ctx, p.kick) // a cancelled task is swept from the queue
	defer stop()
	return <-t.done
}

// Close fails queued jobs with ErrClosed, cancels running ones and waits for them.
func (p *Pool) Close() {
	p.once.Do(func() {
		p.mu.Lock()
		p.closed = true
		p.failAll(ErrClosed)
		p.mu.Unlock()
		close(p.stop)
		p.cancel()
		<-p.loopDone
		p.wg.Wait()
	})
}

// failAll completes every queued task with err. Caller holds mu.
func (p *Pool) failAll(err error) {
	for c := range p.q {
		for _, t := range p.q[c] {
			t.done <- err
		}
		p.q[c] = nil
	}
}

func (p *Pool) loop() {
	defer close(p.loopDone)
	for {
		next := p.schedule()
		var tc <-chan time.Time
		var timer *time.Timer
		if !next.IsZero() {
			timer = time.NewTimer(max(0, time.Until(next)))
			tc = timer.C
		}
		select {
		case <-p.wake:
		case <-tc:
		case <-p.stop:
			if timer != nil {
				timer.Stop()
			}
			return
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

// schedule hands queued jobs to bots and returns when it next needs to run
// on its own (a park or a growth step ends); zero means only on a wake-up.
func (p *Pool) schedule() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	for _, b := range p.bots {
		b.grow(p, now)
	}
	if p.alive() == 0 {
		p.failAll(ErrNoBots)
		return time.Time{}
	}
	for c := range p.q {
		q := p.q[c][:0]
		for _, t := range p.q[c] {
			if err := t.ctx.Err(); err != nil {
				t.done <- err
				continue
			}
			b, w := p.pick(t.job.Wide, t.job.Avoid, now)
			if b == nil {
				q = append(q, t)
				continue
			}
			b.inflight += w
			if b.inflight >= b.limit {
				b.sat = true
			}
			p.wg.Add(1)
			go p.run(t, b, w)
		}
		clear(p.q[c][len(q):]) // drop references to started tasks
		p.q[c] = q
	}
	var next time.Time
	for _, b := range p.bots {
		next = earliest(next, b.nextEvent(now))
	}
	return next
}

func earliest(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

// weight is how many slots a job takes on a bot with the given limit.
func weight(wide bool, limit int) int {
	if wide {
		return max(1, limit-limit/4)
	}
	return 1
}

// pick chooses the usable bot with the most free slots (faster first on a
// tie), so work spreads out and idle bots take it. Caller holds mu.
func (p *Pool) pick(wide bool, avoid []int, now time.Time) (*bot, int) {
	b, w := p.pickFrom(wide, avoid, now)
	if b == nil && len(avoid) > 0 && p.allAvoided(avoid) {
		return p.pickFrom(wide, nil, now) // nowhere else to go
	}
	return b, w
}

func (p *Pool) allAvoided(avoid []int) bool {
	for _, b := range p.bots {
		if !b.dead && !slices.Contains(avoid, b.idx) {
			return false
		}
	}
	return true
}

func (p *Pool) pickFrom(wide bool, avoid []int, now time.Time) (*bot, int) {
	var best *bot
	bw := 0
	for _, b := range p.bots {
		w := weight(wide, b.limit)
		if b.dead || now.Before(b.until) || b.inflight+w > b.limit || slices.Contains(avoid, b.idx) {
			continue
		}
		if best == nil || b.limit-b.inflight > best.limit-best.inflight ||
			(b.limit-b.inflight == best.limit-best.inflight && b.speed > best.speed) {
			best, bw = b, w
		}
	}
	return best, bw
}

func (p *Pool) run(t *task, b *bot, w int) {
	defer p.wg.Done()
	ctx, cancel := context.WithCancel(t.ctx)
	defer cancel()
	defer context.AfterFunc(p.ctx, cancel)() // Close cancels running attempts
	if t.job.Wide {
		ctx = tg.WithThreads(ctx, w)
	}
	err := t.job.Run(ctx, Slot{T: b.t, Bot: b.idx, add: func(n int64) { b.bytes.Add(n) }})
	p.finish(t, b, w, err)
}

// finish decides what a finished attempt means for the job and the bot.
func (p *Pool) finish(t *task, b *bot, w int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	defer p.kick()
	now := time.Now()
	b.inflight -= w
	b.sample(now, p.opt.SpeedTau)

	var fw *tg.FloodWaitError
	switch {
	case err == nil:
		b.failures = 0
		t.done <- nil
	case p.ctx.Err() != nil:
		t.done <- ErrClosed
	case t.ctx.Err() != nil:
		t.done <- t.ctx.Err()
	case errors.As(err, &fw):
		b.flood(p, now, fw.Wait, true)
		p.requeue(t)
	case errors.Is(err, tg.ErrBotDead) || errors.Is(err, tg.ErrClosed):
		b.dead = true
		p.requeue(t)
	case isPermanent(err):
		t.done <- err
	default: // network or unknown: back off, try again, maybe elsewhere
		t.attempts++
		b.failures++
		if t.attempts >= p.opt.MaxAttempts {
			t.done <- fmt.Errorf("pool: giving up after %d attempts: %w", t.attempts, err)
			break
		}
		b.until = later(b.until, now.Add(p.backoff(b.failures)))
		p.requeue(t)
	}
}

// requeue puts t back at the front of its class. Caller holds mu.
func (p *Pool) requeue(t *task) {
	if p.closed { // Close already drained the queue; nobody would finish t
		t.done <- ErrClosed
		return
	}
	p.q[t.job.Class] = append([]*task{t}, p.q[t.job.Class]...)
}

// backoff is base*2^(n-1) up to the max, scaled by a random 0.5..1.0.
func (p *Pool) backoff(n int) time.Duration {
	d := float64(p.opt.BackoffBase) * math.Pow(2, float64(min(n, 32)-1))
	d = min(d, float64(p.opt.BackoffMax))
	return time.Duration(d * (0.5 + rand.Float64()/2))
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// NoteFlood tells the pool about a FLOOD_WAIT the transport absorbed by
// sleeping and retrying (tg.BotParams.OnFlood). The bot's limit shrinks but it
// is not parked: the transport already waited.
func (p *Pool) NoteFlood(bot int, wait time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if bot >= 0 && bot < len(p.bots) && !p.bots[bot].dead {
		p.bots[bot].flood(p, time.Now(), wait, false)
	}
}

// State is a bot's health.
type State int

const (
	Healthy State = iota
	Throttled
	Dead
)

// BotStat is one bot as shown in the progress line.
type BotStat struct {
	Bot      int
	State    State
	Wait     time.Duration // time left while Throttled
	Limit    int           // current in-flight limit
	Max      int
	Inflight int
	Speed    float64 // bytes/s, moving average
}

// Stats returns every bot's state and speed.
func (p *Pool) Stats() []BotStat {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	out := make([]BotStat, len(p.bots))
	for i, b := range p.bots {
		b.sample(now, p.opt.SpeedTau)
		s := BotStat{Bot: b.idx, Limit: b.limit, Max: b.max, Inflight: b.inflight, Speed: b.speed}
		switch {
		case b.dead:
			s.State = Dead
		case now.Before(b.until):
			s.State, s.Wait = Throttled, b.until.Sub(now)
		}
		out[i] = s
	}
	return out
}
