package config

import (
	"strings"
	"testing"
)

func TestDefaultSpeedBuiltIn(t *testing.T) {
	s, err := DefaultSpeed()
	if err != nil {
		t.Fatalf("DefaultSpeed: %v", err)
	}
	want := Speed{
		ConnsPerBot:      4,
		InflightPerConn:  4,
		PartSize:         512 << 10,
		SegmentSize:      512 << 20,
		ReadAheadMin:     4 << 20,
		ReadAheadMax:     256 << 20,
		HeadTailPin:      16 << 20,
		CacheBlock:       4 << 20,
		FloodWaitBackoff: 0.5,
	}
	if s != want {
		t.Errorf("DefaultSpeed() = %+v, want %+v", s, want)
	}
}

func TestDefaultSpeedEnvOverrides(t *testing.T) {
	t.Setenv(envConnsPerBot, "8")
	t.Setenv(envInflightPerConn, "2")
	t.Setenv(envSegmentSize, "1024MiB")
	t.Setenv(envReadAheadMin, "8MiB")
	t.Setenv(envReadAheadMax, "128MiB")
	t.Setenv(envHeadTailPin, "32MiB")
	t.Setenv(envFloodWaitBackoff, "0.25")

	s, err := DefaultSpeed()
	if err != nil {
		t.Fatalf("DefaultSpeed: %v", err)
	}
	want := Speed{
		ConnsPerBot:      8,
		InflightPerConn:  2,
		PartSize:         512 << 10, // a constant, not overridable
		SegmentSize:      1024 << 20,
		ReadAheadMin:     8 << 20,
		ReadAheadMax:     128 << 20,
		HeadTailPin:      32 << 20,
		CacheBlock:       4 << 20,
		FloodWaitBackoff: 0.25,
	}
	if s != want {
		t.Errorf("DefaultSpeed() = %+v, want %+v", s, want)
	}
}

func TestDefaultSpeedEnvErrors(t *testing.T) {
	cases := []struct {
		name    string
		env     map[string]string
		wantSub string
	}{
		{"conns zero", map[string]string{envConnsPerBot: "0"}, "must be >= 1"},
		{"conns not a number", map[string]string{envConnsPerBot: "four"}, "not an integer"},
		{"inflight zero", map[string]string{envInflightPerConn: "0"}, "must be >= 1"},
		{"size garbage", map[string]string{envSegmentSize: "512TB"}, "invalid size"},
		{"read-ahead min zero", map[string]string{envReadAheadMin: "0"}, "read-ahead window invalid"},
		{"read-ahead max zero", map[string]string{envReadAheadMax: "0"}, "read-ahead window invalid"},
		{"segment not a multiple of the part", map[string]string{envSegmentSize: "1000000"}, "multiple of the part size"},
		{"segment over cap", map[string]string{envSegmentSize: "2048MiB"}, "hard cap"},
		{"segment negative", map[string]string{envSegmentSize: "-1MiB"}, "must be >= 1"},
		{"pin zero", map[string]string{envHeadTailPin: "0"}, "must be >= 1"},
		{"backoff zero", map[string]string{envFloodWaitBackoff: "0"}, "between 0 and 1"},
		{"backoff one", map[string]string{envFloodWaitBackoff: "1"}, "between 0 and 1"},
		{"backoff not a float", map[string]string{envFloodWaitBackoff: "half"}, "not a number"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			_, err := DefaultSpeed()
			if err == nil {
				t.Fatal("want error, got nil")
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error %q should mention %q", err, tc.wantSub)
			}
		})
	}
}

func TestDefaultSpeedReadAheadRelation(t *testing.T) {
	t.Setenv(envReadAheadMin, "16MiB")
	t.Setenv(envReadAheadMax, "8MiB")
	_, err := DefaultSpeed()
	if err == nil {
		t.Fatal("want error for read-ahead min > max, got nil")
	}
	if !strings.Contains(err.Error(), "read-ahead window invalid") {
		t.Errorf("error should mention the read-ahead window, got: %v", err)
	}
}

func TestDefaultSpeedEnvFromParentIsSkipped(t *testing.T) {
	// DefaultSpeed must not fail when unrelated TGFUSE_* variables exist
	// in the environment; only the documented tuning knobs are read.
	t.Setenv("TGFUSE_DB", "/tmp/whatever.db")
	t.Setenv("TGFUSE_SOMETHING_ELSE", "1")
	s, err := DefaultSpeed()
	if err != nil {
		t.Fatalf("DefaultSpeed: %v", err)
	}
	if s.ConnsPerBot != DefaultConnsPerBot {
		t.Errorf("ConnsPerBot = %d, want default %d", s.ConnsPerBot, DefaultConnsPerBot)
	}
}

func TestParseSize(t *testing.T) {
	cases := []struct {
		in   string
		want int64
	}{
		{"512", 512},
		{"0", 0},
		{"512KiB", 512 << 10},
		{"512 KiB", 512 << 10},
		{"4MiB", 4 << 20},
		{"1GiB", 1 << 30},
		{"   2MiB   ", 2 << 20},
	}
	for _, tc := range cases {
		got, err := parseSize(tc.in)
		if err != nil {
			t.Errorf("parseSize(%q): %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("parseSize(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestParseSizeErrors(t *testing.T) {
	for _, in := range []string{"", "   ", "abc", "12TB", "1.5MiB", "MiB"} {
		if _, err := parseSize(in); err == nil {
			t.Errorf("parseSize(%q): want error, got nil", in)
		}
	}
}

// The part size is fixed by Telegram's upload rules and by what the
// transports were built for; it is a constant, not a tuning knob.
func TestPartSizeCannotBeOverridden(t *testing.T) {
	t.Setenv("TGFUSE_PART_SIZE", "1MiB")
	s, err := DefaultSpeed()
	if err != nil {
		t.Fatal(err)
	}
	if s.PartSize != DefaultPartSize {
		t.Fatalf("PartSize = %d: an environment variable changed it", s.PartSize)
	}
}

func TestSegmentSizeMustBeAMultipleOfThePartSize(t *testing.T) {
	t.Setenv(envSegmentSize, "1000000") // positive and under the cap, but not a multiple of 512 KiB
	_, err := DefaultSpeed()
	if err == nil || !strings.Contains(err.Error(), "multiple of the part size") {
		t.Fatalf("got %v", err)
	}
	t.Setenv(envSegmentSize, "1024MiB")
	if _, err := DefaultSpeed(); err != nil {
		t.Fatalf("a multiple of the part size refused: %v", err)
	}
}

func TestSizesThatOverflowAreRejected(t *testing.T) {
	if _, err := parseSize("9999999999999GiB"); err == nil {
		t.Fatal("parseSize wrapped around instead of failing")
	}
	t.Setenv(envReadAheadMax, "9999999999999GiB")
	if _, err := DefaultSpeed(); err == nil {
		t.Fatal("an overflowing size was accepted")
	}
}
