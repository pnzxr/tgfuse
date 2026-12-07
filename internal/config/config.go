// Package config loads and validates the tgfuse TOML configuration.
//
// The config file contains credentials and locations only: api_id,
// api_hash, channel_id, cache_dir, [[bots]] tokens, a few optional limits and
// the `tgfuse serve` address and login. The loader rejects
// any other key. All throughput and tuning values live in defaults.go and
// can only be overridden with hidden TGFUSE_* environment variables.
package config

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/pnzxr/tgfuse/internal/encrypt"
)

// Bot is one Telegram bot account used as a transfer worker.
type Bot struct {
	Token string `toml:"token"`
}

// Config is the parsed tgfuse configuration. Only the fields listed here
// are allowed; nothing else may appear in the TOML file.
type Config struct {
	APIID     int    `toml:"api_id"`
	APIHash   string `toml:"api_hash"`
	ChannelID int64  `toml:"channel_id"`
	CacheDir  string `toml:"cache_dir"`
	Bots      []Bot  `toml:"-"` // filled from [[bots]] by decode
	// MaxSpeed caps each bot, upload and download separately, in MiB/s.
	// 0 (or absent) means unlimited. 3 bots at 10 = up to 30 MiB/s each way.
	MaxSpeed float64 `toml:"max_speed"`
	// CacheMaxGB caps the disk block cache, in GiB. 0 (or absent) means the
	// automatic size (a share of the drive's free space). Staged writes are
	// not part of it.
	CacheMaxGB float64 `toml:"cache_max_gb"`
	// CacheMaxAgeHours is how long a block may stay in the disk cache after
	// it was stored. Absent means DefaultCacheMaxAge; 0 means never expire.
	CacheMaxAgeHours *float64 `toml:"cache_max_age_hours"`
	// EncryptionKey, 64 hex characters, encrypts the contents of files stored
	// from now on (AES-256, see package encrypt). Absent means files are stored
	// as they are. Losing the key loses every file encrypted with it.
	EncryptionKey string `toml:"encryption_key"`
	EncKey        []byte `toml:"-"` // EncryptionKey decoded; nil when none is set
	// `tgfuse serve` settings. Absent host and port mean DefaultServeHost and
	// DefaultServePort. User and password go together: with both set the
	// server asks for them; a host other than loopback requires them.
	ServeHost     string `toml:"serve_host"`
	ServePort     int    `toml:"serve_port"`
	ServeUser     string `toml:"serve_user"`
	ServePassword string `toml:"serve_password"`
}

// ServeLoopback reports whether `tgfuse serve` binds to this machine only.
func (c *Config) ServeLoopback() bool { return net.ParseIP(c.ServeHost).IsLoopback() }

// ServeAddr is the host:port `tgfuse serve` listens on.
func (c *Config) ServeAddr() string {
	return net.JoinHostPort(c.ServeHost, strconv.Itoa(c.ServePort))
}

// CacheMaxAge is the cache expiry from the config; 0 means never.
func (c *Config) CacheMaxAge() time.Duration {
	if c.CacheMaxAgeHours == nil {
		return DefaultCacheMaxAge
	}
	return time.Duration(*c.CacheMaxAgeHours * float64(time.Hour))
}

// Load reads the TOML config file at path, rejects unknown keys and
// validates every required field.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return decode(data)
}

// botEntry is one [[bots]] block; token is a string or an array of strings.
type botEntry struct {
	Token any `toml:"token"`
}

type rawConfig struct {
	Config
	RawBots []botEntry `toml:"bots"`
}

func decode(data []byte) (*Config, error) {
	var raw rawConfig
	md, err := toml.Decode(string(data), &raw)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	cfg := raw.Config
	for i, b := range raw.RawBots {
		switch t := b.Token.(type) {
		case nil:
			cfg.Bots = append(cfg.Bots, Bot{})
		case string:
			cfg.Bots = append(cfg.Bots, Bot{Token: t})
		case []any:
			for _, v := range t {
				s, ok := v.(string)
				if !ok {
					return nil, fmt.Errorf("config: bots[%d].token: array must hold strings", i)
				}
				cfg.Bots = append(cfg.Bots, Bot{Token: s})
			}
		default:
			return nil, fmt.Errorf("config: bots[%d].token must be a string or an array of strings", i)
		}
	}
	if undecoded := md.Undecoded(); len(undecoded) > 0 {
		keys := make([]string, 0, len(undecoded))
		hint := ""
		for _, k := range undecoded {
			keys = append(keys, k.String())
			if strings.HasPrefix(k.String(), "bots.") {
				hint = " (keys written after a [[bots]] line belong to that bot: put the others above the first [[bots]])"
			}
		}
		return nil, fmt.Errorf("config: unknown keys: %s%s", strings.Join(keys, ", "), hint)
	}
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if err := cfg.resolveCacheDir(); err != nil {
		return nil, fmt.Errorf("config: cache_dir: %w", err)
	}
	return &cfg, nil
}

// resolveCacheDir expands a leading "~" to the home directory and makes the
// path absolute: a relative cache_dir would otherwise follow the working
// directory of whatever started the mount (a systemd unit runs in "/").
func (c *Config) resolveCacheDir() error {
	d := c.CacheDir
	if d == "~" || strings.HasPrefix(d, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		d = filepath.Join(home, d[1:])
	}
	abs, err := filepath.Abs(d)
	if err != nil {
		return err
	}
	c.CacheDir = abs
	return nil
}

// PermWarning returns a warning if the config file can be read by other
// users (it holds the api_hash and the bot tokens), else "". A file it cannot
// stat gives "": Load reports that.
func PermWarning(path string) string {
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm()&0o077 == 0 {
		return ""
	}
	return fmt.Sprintf("warning: %s is readable by other users (mode %04o) but holds your bot tokens and api_hash; run: chmod 600 %s",
		path, st.Mode().Perm(), path)
}

func (c *Config) validate() error {
	var problems []string
	switch {
	case c.APIID == 0:
		problems = append(problems, "api_id is missing (must be a non-zero integer)")
	case c.APIID < 0:
		problems = append(problems, "api_id must be positive")
	}
	if strings.TrimSpace(c.APIHash) == "" {
		problems = append(problems, "api_hash is missing")
	}
	if c.ChannelID == 0 {
		problems = append(problems, "channel_id is missing (must be a non-zero integer)")
	}
	if strings.TrimSpace(c.CacheDir) == "" {
		problems = append(problems, "cache_dir is missing")
	}
	if c.MaxSpeed < 0 {
		problems = append(problems, "max_speed must be >= 0 (MiB/s per bot, 0 = unlimited)")
	}
	if c.CacheMaxGB < 0 {
		problems = append(problems, "cache_max_gb must be >= 0 (GiB, 0 = automatic)")
	}
	if c.CacheMaxAgeHours != nil && *c.CacheMaxAgeHours < 0 {
		problems = append(problems, "cache_max_age_hours must be >= 0 (0 = never expire)")
	}
	if strings.TrimSpace(c.EncryptionKey) != "" {
		k, err := encrypt.ParseKey(c.EncryptionKey)
		if err != nil {
			problems = append(problems, err.Error())
		}
		c.EncKey = k
	}
	if c.ServeHost == "" {
		c.ServeHost = DefaultServeHost
	}
	if c.ServePort == 0 {
		c.ServePort = DefaultServePort
	}
	if net.ParseIP(c.ServeHost) == nil {
		problems = append(problems, "serve_host must be an IP address such as 127.0.0.1 (or 0.0.0.0 for all interfaces)")
	}
	if c.ServePort < 1 || c.ServePort > 65535 {
		problems = append(problems, "serve_port must be 1-65535")
	}
	if (c.ServeUser == "") != (c.ServePassword == "") {
		problems = append(problems, "serve_user and serve_password must be set together")
	}
	if c.ServePassword != "" && len(c.ServePassword) < MinServePasswordLen {
		problems = append(problems, fmt.Sprintf("serve_password must be at least %d characters", MinServePasswordLen))
	}
	if net.ParseIP(c.ServeHost) != nil && !c.ServeLoopback() && c.ServePassword == "" {
		problems = append(problems, "serve_host is not a loopback address: serve_user and serve_password are required")
	}
	if len(c.Bots) == 0 {
		problems = append(problems, "no bots: at least one [[bots]] entry with a token is required")
	}
	for i, b := range c.Bots {
		if strings.TrimSpace(b.Token) == "" {
			problems = append(problems, fmt.Sprintf("bots[%d].token is empty", i))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("invalid config:\n  - %s", strings.Join(problems, "\n  - "))
	}
	return nil
}
