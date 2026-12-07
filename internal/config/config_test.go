package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const validTOML = `
# Full example with two bots.
api_id = 12345
api_hash = "0123456789abcdef0123456789abcdef"
channel_id = -1001234567890
cache_dir = "/var/cache/tgfuse"

[[bots]]
token = "1111111111:AAAA-token-one"

[[bots]]
token = "2222222222:BBBB-token-two"
`

func TestDecodeValid(t *testing.T) {
	cfg, err := decode([]byte(validTOML))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if cfg.APIID != 12345 {
		t.Errorf("APIID = %d, want 12345", cfg.APIID)
	}
	if cfg.APIHash != "0123456789abcdef0123456789abcdef" {
		t.Errorf("APIHash = %q", cfg.APIHash)
	}
	if cfg.ChannelID != -1001234567890 {
		t.Errorf("ChannelID = %d, want -1001234567890", cfg.ChannelID)
	}
	if cfg.CacheDir != "/var/cache/tgfuse" {
		t.Errorf("CacheDir = %q", cfg.CacheDir)
	}
	if len(cfg.Bots) != 2 {
		t.Fatalf("len(Bots) = %d, want 2", len(cfg.Bots))
	}
	if cfg.Bots[0].Token != "1111111111:AAAA-token-one" {
		t.Errorf("Bots[0].Token = %q", cfg.Bots[0].Token)
	}
	if cfg.Bots[1].Token != "2222222222:BBBB-token-two" {
		t.Errorf("Bots[1].Token = %q", cfg.Bots[1].Token)
	}
}

func TestLoadMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "does-not-exist.toml")
	_, err := Load(path)
	if err == nil {
		t.Fatal("Load: want error for missing file, got nil")
	}
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) {
		t.Errorf("Load: want *os.PathError in the chain, got %T: %v", err, err)
	}
}

func TestLoadRealFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tgfuse.toml")
	if err := os.WriteFile(path, []byte(validTOML), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.ChannelID != -1001234567890 {
		t.Errorf("ChannelID = %d, want -1001234567890", cfg.ChannelID)
	}
}

func TestDecodeUnknownKey(t *testing.T) {
	_, err := decode([]byte(validTOML + `
max_conns = 99
`))
	if err == nil {
		t.Fatal("want error for unknown key, got nil")
	}
	if !strings.Contains(err.Error(), "max_conns") {
		t.Errorf("error should name the unknown key, got: %v", err)
	}
}

func TestDecodeMalformedTOML(t *testing.T) {
	_, err := decode([]byte("api_id = not-a-number"))
	if err == nil {
		t.Fatal("want error for malformed TOML, got nil")
	}
}

func TestValidateErrors(t *testing.T) {
	cases := []struct {
		name    string
		toml    string
		wantSub string // substring the error must mention
	}{
		{"empty file", ``, "api_id"},
		{"api_id zero", `
api_hash = "h"
channel_id = -1
cache_dir = "/x"
[[bots]]
token = "t"
`, "api_id"},
		{"api_id negative", `
api_id = -5
api_hash = "h"
channel_id = -1
cache_dir = "/x"
[[bots]]
token = "t"
`, "api_id"},
		{"api_hash empty", `
api_id = 1
api_hash = "   "
channel_id = -1
cache_dir = "/x"
[[bots]]
token = "t"
`, "api_hash"},
		{"channel_id zero", `
api_id = 1
api_hash = "h"
channel_id = 0
cache_dir = "/x"
[[bots]]
token = "t"
`, "channel_id"},
		{"cache_dir empty", `
api_id = 1
api_hash = "h"
channel_id = -1
cache_dir = ""
[[bots]]
token = "t"
`, "cache_dir"},
		{"no bots", `
api_id = 1
api_hash = "h"
channel_id = -1
cache_dir = "/x"
`, "no bots"},
		{"empty bot token", `
api_id = 1
api_hash = "h"
channel_id = -1
cache_dir = "/x"
[[bots]]
token = ""
`, "bots[0].token"},
		{"second bot token empty", `
api_id = 1
api_hash = "h"
channel_id = -1
cache_dir = "/x"
[[bots]]
token = "t"
[[bots]]
token = ""
`, "bots[1].token"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decode([]byte(tc.toml))
			if err == nil {
				t.Fatal("want validation error, got nil")
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error %q should mention %q", err, tc.wantSub)
			}
		})
	}
}

func TestDecodeSingleBot(t *testing.T) {
	cfg, err := decode([]byte(`
api_id = 1
api_hash = "h"
channel_id = -1
cache_dir = "/x"
[[bots]]
token = "t"
`))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(cfg.Bots) != 1 || cfg.Bots[0].Token != "t" {
		t.Errorf("Bots = %+v, want one token %q", cfg.Bots, "t")
	}
}
func TestPermWarning(t *testing.T) {
	p := filepath.Join(t.TempDir(), "tgfuse.toml")
	if err := os.WriteFile(p, []byte(validTOML), 0o600); err != nil {
		t.Fatal(err)
	}
	if w := PermWarning(p); w != "" {
		t.Fatalf("0600 warned: %s", w)
	}
	for _, mode := range []os.FileMode{0o640, 0o604, 0o644, 0o666} {
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
		w := PermWarning(p)
		if !strings.Contains(w, "chmod 600") || !strings.Contains(w, p) {
			t.Errorf("mode %o: warning %q", mode, w)
		}
	}
	if w := PermWarning(filepath.Join(t.TempDir(), "missing.toml")); w != "" {
		t.Fatalf("a missing file warned: %s", w) // Load reports that one
	}
}

func TestCacheDirIsExpandedAndAbsolute(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skip(err)
	}
	for in, want := range map[string]string{
		"~/tgcache":       filepath.Join(home, "tgcache"),
		"~":               home,
		"/var/cache/tg":   "/var/cache/tg",
		"/var/cache/tg/":  "/var/cache/tg",
		"relative/cache":  "",
		"~other/not-mine": "", // only the current user's ~ is expanded
	} {
		cfg, err := decode([]byte(strings.Replace(validTOML, "/var/cache/tgfuse", in, 1)))
		if err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		got := cfg.CacheDir
		if !filepath.IsAbs(got) {
			t.Errorf("%q: %q is not absolute; it would follow the working directory", in, got)
		}
		if want != "" && got != want {
			t.Errorf("%q: got %q, want %q", in, got, want)
		}
		if strings.Contains(got, "~") && in[0] == '~' && (in == "~" || strings.HasPrefix(in, "~/")) {
			t.Errorf("%q: ~ left in %q", in, got)
		}
	}
}

func TestBotTokenArray(t *testing.T) {
	cfg, err := decode([]byte(strings.Split(validTOML, "[[bots]]")[0] + `
[[bots]]
token = ["a:1", "b:2"]
[[bots]]
token = "c:3"
`))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Bots) != 3 || cfg.Bots[1].Token != "b:2" || cfg.Bots[2].Token != "c:3" {
		t.Fatalf("bots = %+v", cfg.Bots)
	}
}

func TestCacheOptions(t *testing.T) {
	cfg, err := decode([]byte(validTOML))
	if err != nil || cfg.CacheMaxGB != 0 || cfg.CacheMaxAge() != DefaultCacheMaxAge {
		t.Fatalf("defaults: %+v %v", cfg, err)
	}
	cfg, err = decode([]byte("cache_max_gb = 5\ncache_max_age_hours = 0.5\n" + validTOML))
	if err != nil || cfg.CacheMaxGB != 5 || cfg.CacheMaxAge().Minutes() != 30 {
		t.Fatalf("set: %+v %v", cfg, err)
	}
	if cfg, err = decode([]byte("cache_max_age_hours = 0\n" + validTOML)); err != nil || cfg.CacheMaxAge() != 0 {
		t.Fatalf("never: %v", err)
	}
	for _, bad := range []string{"cache_max_gb = -1\n", "cache_max_age_hours = -2\n"} {
		if _, err := decode([]byte(bad + validTOML)); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestServeSettings(t *testing.T) {
	// Top-level keys go before the first [[bots]] table.
	with := func(extra string) string { return extra + "\n" + validTOML }
	const pw = "a-long-enough-password"

	cfg, err := decode([]byte(validTOML))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ServeAddr() != "127.0.0.1:8384" || !cfg.ServeLoopback() {
		t.Errorf("defaults: %s loopback=%v", cfg.ServeAddr(), cfg.ServeLoopback())
	}

	cfg, err = decode([]byte(with(`serve_host = "0.0.0.0"
serve_port = 9000
serve_user = "me"
serve_password = "` + pw + `"`)))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ServeAddr() != "0.0.0.0:9000" || cfg.ServeLoopback() {
		t.Errorf("network: %s loopback=%v", cfg.ServeAddr(), cfg.ServeLoopback())
	}

	for name, extra := range map[string]string{
		"network without login": `serve_host = "0.0.0.0"`,
		"user without password": `serve_user = "me"`,
		"password without user": `serve_password = "` + pw + `"`,
		"short password":        "serve_user = \"me\"\nserve_password = \"short\"",
		"host name":             `serve_host = "localhost"`,
		"bad port":              `serve_port = 70000`,
		"negative port":         `serve_port = -1`,
	} {
		if _, err := decode([]byte(with(extra))); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestKeyBelowBotsGetsAHint(t *testing.T) {
	_, err := decode([]byte(validTOML + "\nserve_port = 9000\n"))
	if err == nil || !strings.Contains(err.Error(), "bots.serve_port") || !strings.Contains(err.Error(), "above the first [[bots]]") {
		t.Fatalf("want a hint about key order, got: %v", err)
	}
}

func TestEncryptionKey(t *testing.T) {
	key := strings.Repeat("0123456789abcdef", 4)
	cfg, err := decode([]byte("encryption_key = \"" + key + "\"\n" + validTOML))
	if err != nil || len(cfg.EncKey) != 32 {
		t.Fatalf("good key: %v, %d bytes", err, len(cfg.EncKey))
	}
	if cfg, err = decode([]byte(validTOML)); err != nil || cfg.EncKey != nil {
		t.Fatalf("no key must mean no encryption: %v %v", err, cfg.EncKey)
	}
	_, err = decode([]byte("encryption_key = \"not-a-key-1234\"\n" + validTOML))
	if err == nil || strings.Contains(err.Error(), "not-a-key-1234") {
		t.Fatalf("a bad key must be refused without echoing it: %v", err)
	}
}
