package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/net/netutil"

	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/davfs"
	"github.com/pnzxr/tgfuse/internal/engine/cache"
	"github.com/pnzxr/tgfuse/internal/engine/reader"
	"github.com/pnzxr/tgfuse/internal/fsops"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/stats"
)

func newServeCmd(cfgPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "serve",
		Short: "Serve the stored files read-only over WebDAV (serve_host/serve_port in the config; for OpenList etc.)",
		Args:  cobra.NoArgs,
		RunE:  func(cmd *cobra.Command, _ []string) error { return runServe(cmd, *cfgPath) },
	}
}

func runServe(cmd *cobra.Command, cfgPath string) error {
	ctx, stop := signalContext(cmd)
	defer stop()
	cfg, err := loadConfig(cfgPath)
	if err != nil {
		return err
	}
	speed, err := config.DefaultSpeed()
	if err != nil {
		return err
	}
	dbPath, err := meta.DefaultPath()
	if err != nil {
		return err
	}
	db, err := meta.Open(ctx, dbPath)
	if err != nil {
		return err
	}
	defer db.Close()
	// Shares the cache folder with a mount, so only one of them at a time.
	unlock, err := fsops.LockMount(dbPath)
	if err != nil {
		return err
	}
	defer unlock()
	ca, err := cache.Open(cache.Options{Dir: cfg.CacheDir, DiskBytes: int64(cfg.CacheMaxGB * (1 << 30))})
	if err != nil {
		return fmt.Errorf("cache dir: %w", err)
	}
	p, closePool, err := openPool(ctx, cfg, speed)
	if err != nil {
		return err
	}
	defer closePool()
	if err := fsops.SweepCache(ctx, db, ca); err != nil {
		return fmt.Errorf("cache sweep: %w", err)
	}
	fctx, cancelFetch := context.WithCancel(context.Background())
	defer cancelFetch()
	src := reader.New(fctx, p, ca, speed.CacheBlock)
	src.RAMin, src.RAMax, src.Slack, src.PinBytes = speed.ReadAheadMin, speed.ReadAheadMax, speed.ReadAheadMin, speed.HeadTailPin
	src.SetKey(cfg.EncKey)

	// Like a mount, serve is the one process that removes the Telegram messages
	// of deleted files (`tgfuse rm` leaves them to it) and expires old blocks.
	var bg sync.WaitGroup
	bg.Add(3)
	go func() {
		defer bg.Done()
		stats.Run(fctx, stats.Path(dbPath), config.DefaultStatsEvery, func() stats.Snapshot { return collectStats(ca, src, p) })
	}()
	go func() {
		defer bg.Done()
		t := time.NewTicker(config.DefaultCacheSweepEvery)
		defer t.Stop()
		for {
			if age := cfg.CacheMaxAge(); age > 0 {
				ca.Expire(age)
			}
			select {
			case <-fctx.Done():
				return
			case <-t.C:
			}
		}
	}()
	go func() {
		defer bg.Done()
		(&fsops.Purger{DB: db, Pool: p, ChannelID: cfg.ChannelID, InUse: src.InUse,
			OnRemoved: func(ids []int64) { ca.DropSegments(cfg.ChannelID, ids) },
		}).Run(fctx, config.DefaultPurgeEvery,
			func(err error) { fmt.Fprintf(os.Stderr, "background delete: %v\n", err) })
	}()

	ln, err := net.Listen("tcp", cfg.ServeAddr()) // an IP literal, so it binds that address only
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	ln = netutil.LimitListener(ln, config.DefaultServeMaxConns)
	srv := &http.Server{
		Handler: davfs.Handler(&davfs.FS{DB: db, Src: src, ChannelID: cfg.ChannelID},
			davfs.Access{Loopback: cfg.ServeLoopback(), User: cfg.ServeUser, Password: cfg.ServePassword}),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second, // requests only; no write timeout, a movie takes hours
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    16 << 10,
		BaseContext:       func(net.Listener) context.Context { return fctx },
	}
	go func() {
		<-ctx.Done()
		sctx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		if srv.Shutdown(sctx) != nil {
			srv.Close()
		}
	}()
	where := "this machine only"
	if !cfg.ServeLoopback() {
		where = "network: the login travels unencrypted, use it only on a trusted network or behind a TLS proxy"
	}
	fmt.Printf("serving read-only WebDAV on http://%s/ (%s); Ctrl-C to stop\n", ln.Addr(), where)
	err = srv.Serve(ln)
	cancelFetch()
	bg.Wait()
	if !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
