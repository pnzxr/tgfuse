package config

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

// Throughput and tuning defaults.
//
// These are starting points, not promises: the engine auto-tunes some of
// them at runtime (read-ahead window, per-bot in-flight limit). None of
// these are exposed in the TOML config file. For tests and benchmarks each
// one can be overridden with a hidden TGFUSE_* environment variable; the
// loader never logs or documents these as stable surface.
const (
	// DefaultConnsPerBot is how many MTProto connections each bot opens.
	DefaultConnsPerBot = 4

	// DefaultInflightPerConn is the number of requests each connection
	// may have in flight, so a healthy bot runs
	// DefaultConnsPerBot*DefaultInflightPerConn requests concurrently.
	DefaultInflightPerConn = 4

	// DefaultPartSize is the chunk size used for uploads and downloads.
	DefaultPartSize = 512 << 10 // 512 KiB

	// DefaultSegmentSize is how large one segment (one Telegram document)
	// is allowed to become. Small enough to keep uploads resumable,
	// large enough to keep the message count low.
	DefaultSegmentSize = 512 << 20 // 512 MiB

	// MaxSegmentSize is the hard size cap for a segment. It is a Telegram
	// limit, not a tuning knob, so it cannot be overridden above this.
	MaxSegmentSize = 2000 << 20 // 2000 MiB

	// DefaultReadAheadMin is the initial read-ahead window for sequential
	// reads; it doubles until DefaultReadAheadMax while reads stay
	// sequential and resets to the minimum on a seek.
	DefaultReadAheadMin = 4 << 20 // 4 MiB

	// DefaultReadAheadMax is the largest read-ahead window.
	DefaultReadAheadMax = 256 << 20 // 256 MiB

	// DefaultHeadTailPin is how much of the start and the end of every
	// file is fetched and pinned in the disk cache on first open.
	DefaultHeadTailPin = 16 << 20 // 16 MiB

	// DefaultFloodWaitBackoff is the factor applied to a bot's in-flight
	// limit when Telegram answers with FloodWait: the limit is multiplied
	// by x0.5, then recovers slowly afterwards.
	DefaultFloodWaitBackoff = 0.5

	// DefaultMaxAbsorbedFlood is the longest FLOOD_WAIT a transport sleeps out
	// inside a request. A longer one is returned to the pool instead, which
	// parks that bot and gives the job to another. A tuning value, not a
	// Telegram limit.
	DefaultMaxAbsorbedFlood = 15 * time.Second

	// DefaultReadTimeout is how long one FUSE read may wait for its blocks
	// before it fails with EIO: a player is better off with an error than
	// with a read that never returns because every bot is flooded.
	DefaultReadTimeout = 60 * time.Second

	// DefaultRecoverEvery is how long a bot must stay healthy before its
	// in-flight limit grows by one after a FloodWait.
	DefaultRecoverEvery = 5 * time.Second

	// DefaultGrowGain is the speed gain (x1.02) a +1 step has to bring,
	// measured over one recover interval; without it the bot has hit its
	// throughput ceiling and stops growing for a while.
	DefaultGrowGain = 1.02

	// DefaultSpeedTau is the time constant of a bot's moving-average speed.
	DefaultSpeedTau = 5 * time.Second

	// DefaultBackoffBase and DefaultBackoffMax bound the exponential backoff
	// (with jitter) after a network error; DefaultMaxAttempts is how often a
	// job is tried before its error is returned.
	DefaultBackoffBase = 500 * time.Millisecond
	DefaultBackoffMax  = 30 * time.Second
	DefaultMaxAttempts = 5

	// DefaultMemoryLimit is the soft limit passed to debug.SetMemoryLimit so
	// the garbage collector works harder instead of letting the heap grow to
	// twice its live size. It keeps a mount under the 500 MB budget, which
	// also covers memory the Go runtime does not count (SQLite, kernel
	// buffers). An explicit GOMEMLIMIT environment variable wins.
	DefaultMemoryLimit = 400 << 20

	// DefaultMemCache is the in-memory block cache size.
	DefaultMemCache = 256 << 20 // 256 MiB

	// DefaultDiskCacheFraction is the share of the cache drive's free space
	// the disk block cache may fill.
	DefaultDiskCacheFraction = 0.10

	// DefaultCacheMaxAge is how long a block may stay in the disk cache after
	// it was stored (cache_max_age_hours overrides); the next sweep removes older ones (pinned ones too, they
	// are fetched again when their file is opened).
	DefaultCacheMaxAge = 6 * time.Hour

	// DefaultCacheSweepEvery is how often a running mount looks for expired blocks.
	DefaultCacheSweepEvery = 10 * time.Minute

	// DefaultCacheBlock is the unit of caching and fetching inside a segment;
	// a multiple of the part size.
	DefaultCacheBlock = 4 << 20 // 4 MiB

	// DefaultServeHost and DefaultServePort are where `tgfuse serve` listens
	// when the config does not say: this machine only.
	DefaultServeHost = "127.0.0.1"
	DefaultServePort = 8384

	// DefaultUploadFiles is how many files of a folder upload run at once
	// (`tgfuse upload -j`); MaxUploadFiles is the most it accepts.
	DefaultUploadFiles = 4
	MaxUploadFiles     = 32

	// DefaultServeMaxConns caps open connections to `tgfuse serve`, so a flood
	// of them cannot use up memory or file descriptors.
	DefaultServeMaxConns = 128

	// MinServePasswordLen is the shortest serve_password accepted.
	MinServePasswordLen = 12

	// StageDirName is the folder inside cache_dir where files written through
	// the mount wait for their upload.
	StageDirName = "staging"

	// DefaultVirtualSize is the capacity statfs reports for the mount.
	DefaultVirtualSize = 1 << 50 // 1 PiB

	// DefaultDeleteBatch is how many Telegram messages one background
	// delete job removes (the documented per-call limit).
	DefaultDeleteBatch = 100

	// DefaultPurgeEvery is how often a running mount looks for messages of
	// deleted files to remove.
	DefaultPurgeEvery = 30 * time.Second

	// DefaultPrefetchParallel is how many blocks read-ahead may have in
	// flight at once (blocks are 4 MiB, so this also bounds their buffers).
	DefaultPrefetchParallel = 16

	// DefaultWarmParallel is how many head/tail blocks warming may have in
	// flight at once. Warming is background work that can wait a long time
	// behind playback and uploads, so it has its own slots: stuck warm-ups
	// must never take read-ahead's.
	DefaultWarmParallel = 4

	// DefaultPinFraction is the most of the disk cache that pinned head/tail
	// blocks may take; beyond it blocks are cached normally.
	DefaultPinFraction = 0.5

	// Hedged playback reads: after DefaultHedgeMinSamples fetches, a request
	// slower than the recent p95 (but at least DefaultHedgeFloor) is also sent
	// to another bot, for at most DefaultHedgeMaxPercent percent of requests.
	DefaultHedgeMinSamples = 20
	DefaultHedgeFloor      = 50 * time.Millisecond
	DefaultHedgeMaxPercent = 10

	// DefaultStatsEvery is how often a mount writes the numbers `tgfuse stats` shows.
	DefaultStatsEvery = time.Second
)

// Hidden environment variables that override the defaults above.
const (
	envConnsPerBot      = "TGFUSE_CONNS_PER_BOT"
	envInflightPerConn  = "TGFUSE_INFLIGHT_PER_CONN"
	envSegmentSize      = "TGFUSE_SEGMENT_SIZE"
	envReadAheadMin     = "TGFUSE_READAHEAD_MIN"
	envReadAheadMax     = "TGFUSE_READAHEAD_MAX"
	envHeadTailPin      = "TGFUSE_HEAD_TAIL_PIN"
	envFloodWaitBackoff = "TGFUSE_FLOODWAIT_BACKOFF"
)

// Speed holds the effective speed/tuning values for one run.
type Speed struct {
	ConnsPerBot      int
	InflightPerConn  int
	PartSize         int64 // bytes
	SegmentSize      int64 // bytes
	ReadAheadMin     int64 // bytes
	ReadAheadMax     int64 // bytes
	HeadTailPin      int64 // bytes
	CacheBlock       int64 // bytes
	FloodWaitBackoff float64
}

// DefaultSpeed returns the built-in speed defaults, overridden by any
// hidden TGFUSE_* environment variables that are set. It reports an error
// for malformed or nonsensical overrides instead of silently guessing.
func DefaultSpeed() (Speed, error) {
	s := Speed{
		ConnsPerBot:      DefaultConnsPerBot,
		InflightPerConn:  DefaultInflightPerConn,
		PartSize:         DefaultPartSize,
		SegmentSize:      DefaultSegmentSize,
		ReadAheadMin:     DefaultReadAheadMin,
		ReadAheadMax:     DefaultReadAheadMax,
		HeadTailPin:      DefaultHeadTailPin,
		CacheBlock:       DefaultCacheBlock,
		FloodWaitBackoff: DefaultFloodWaitBackoff,
	}

	if err := intFromEnv(envConnsPerBot, &s.ConnsPerBot); err != nil {
		return Speed{}, err
	}
	if err := intFromEnv(envInflightPerConn, &s.InflightPerConn); err != nil {
		return Speed{}, err
	}
	if err := sizeFromEnv(envSegmentSize, &s.SegmentSize); err != nil {
		return Speed{}, err
	}
	if err := sizeFromEnv(envReadAheadMin, &s.ReadAheadMin); err != nil {
		return Speed{}, err
	}
	if err := sizeFromEnv(envReadAheadMax, &s.ReadAheadMax); err != nil {
		return Speed{}, err
	}
	if err := sizeFromEnv(envHeadTailPin, &s.HeadTailPin); err != nil {
		return Speed{}, err
	}
	if err := floatFromEnv(envFloodWaitBackoff, &s.FloodWaitBackoff); err != nil {
		return Speed{}, err
	}

	if err := s.validate(); err != nil {
		return Speed{}, err
	}
	return s, nil
}

func (s Speed) validate() error {
	var problems []string
	if s.ConnsPerBot < 1 {
		problems = append(problems, fmt.Sprintf("%s must be >= 1 (got %d)", envConnsPerBot, s.ConnsPerBot))
	}
	if s.InflightPerConn < 1 {
		problems = append(problems, fmt.Sprintf("%s must be >= 1 (got %d)", envInflightPerConn, s.InflightPerConn))
	}
	if s.SegmentSize < 1 {
		problems = append(problems, fmt.Sprintf("%s must be >= 1 byte (got %d)", envSegmentSize, s.SegmentSize))
	}
	if s.SegmentSize%s.PartSize != 0 {
		problems = append(problems, fmt.Sprintf("%s (%d) must be a multiple of the part size (%d)", envSegmentSize, s.SegmentSize, s.PartSize))
	}
	if s.SegmentSize > MaxSegmentSize {
		problems = append(problems, fmt.Sprintf("%s exceeds the hard cap of %d bytes (got %d)", envSegmentSize, MaxSegmentSize, s.SegmentSize))
	}
	if s.ReadAheadMin < 1 || s.ReadAheadMax < s.ReadAheadMin {
		problems = append(problems, fmt.Sprintf("read-ahead window invalid: min %d, max %d", s.ReadAheadMin, s.ReadAheadMax))
	}
	if s.CacheBlock < s.PartSize || s.CacheBlock%s.PartSize != 0 {
		problems = append(problems, fmt.Sprintf("cache block (%d) must be a multiple of the part size (%d)", s.CacheBlock, s.PartSize))
	}
	if s.HeadTailPin < 1 {
		problems = append(problems, fmt.Sprintf("%s must be >= 1 byte (got %d)", envHeadTailPin, s.HeadTailPin))
	}
	if s.FloodWaitBackoff <= 0 || s.FloodWaitBackoff >= 1 {
		problems = append(problems, fmt.Sprintf("%s must be between 0 and 1, exclusive (got %v)", envFloodWaitBackoff, s.FloodWaitBackoff))
	}
	if len(problems) > 0 {
		return fmt.Errorf("invalid speed defaults:\n  - %s", strings.Join(problems, "\n  - "))
	}
	return nil
}

func intFromEnv(name string, out *int) error {
	v, ok := os.LookupEnv(name)
	if !ok {
		return nil
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return fmt.Errorf("%s: not an integer (%q)", name, v)
	}
	*out = n
	return nil
}

func floatFromEnv(name string, out *float64) error {
	v, ok := os.LookupEnv(name)
	if !ok {
		return nil
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil {
		return fmt.Errorf("%s: not a number (%q)", name, v)
	}
	*out = f
	return nil
}

func sizeFromEnv(name string, out *int64) error {
	v, ok := os.LookupEnv(name)
	if !ok {
		return nil
	}
	n, err := parseSize(v)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	*out = n
	return nil
}

// parseSize parses a byte size as a plain integer (bytes) or with an
// optional KiB/MiB/GiB suffix (powers of 1024). Whitespace is ignored.
func parseSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("empty size")
	}
	mult := int64(1)
	for _, suffix := range suffixes {
		if strings.HasSuffix(s, suffix.name) {
			mult = suffix.mult
			s = strings.TrimSpace(strings.TrimSuffix(s, suffix.name))
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q (use bytes or a KiB/MiB/GiB suffix)", strings.TrimSpace(s))
	}
	if n > math.MaxInt64/mult || n < math.MinInt64/mult {
		return 0, fmt.Errorf("size %q is too large", strings.TrimSpace(s))
	}
	return n * mult, nil
}

var suffixes = []struct {
	name string
	mult int64
}{
	{"KiB", 1 << 10},
	{"MiB", 1 << 20},
	{"GiB", 1 << 30},
}
