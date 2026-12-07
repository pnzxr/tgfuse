package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"time"

	"github.com/spf13/cobra"

	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/engine/cache"
	"github.com/pnzxr/tgfuse/internal/engine/reader"
	"github.com/pnzxr/tgfuse/internal/fsops"
	"github.com/pnzxr/tgfuse/internal/fusefs"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/pool"
	"github.com/pnzxr/tgfuse/internal/stats"
	"github.com/pnzxr/tgfuse/internal/transfer"
)

func newMountCmd(cfgPath *string) *cobra.Command {
	var opts []string
	cmd := &cobra.Command{
		Use:   "mount <folder>",
		Short: "Mount the stored files (-o allow_other,uid=N,gid=N,ro)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runMount(cmd, *cfgPath, args[0], opts)
		},
	}
	cmd.Flags().StringSliceVarP(&opts, "option", "o", nil, "mount options: allow_other, uid=N, gid=N (comma separated or repeated)")
	return cmd
}

func runMount(cmd *cobra.Command, cfgPath, folder string, rawOpts []string) error {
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
	mo, err := fusefs.ParseOptions(rawOpts, uint32(os.Getuid()), uint32(os.Getgid()))
	if err != nil {
		return err
	}
	if st, err := os.Stat(folder); err != nil || !st.IsDir() {
		return fmt.Errorf("mount point %q must be an existing directory", folder)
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
	// One mount per database: it alone removes deleted files' messages, and
	// only it knows which files are open.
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

	// Pinned blocks of files deleted while no mount was running are dead weight.
	if err := fsops.SweepCache(ctx, db, ca); err != nil {
		return fmt.Errorf("cache sweep: %w", err)
	}
	// Fetches live as long as the mount, not as long as one read.
	fctx, cancelFetch := context.WithCancel(context.Background())
	defer cancelFetch()
	src := reader.New(fctx, p, ca, speed.CacheBlock)
	src.RAMin, src.RAMax, src.Slack, src.PinBytes = speed.ReadAheadMin, speed.ReadAheadMax, speed.ReadAheadMin, speed.HeadTailPin
	src.SetKey(cfg.EncKey)
	env := &transfer.Env{DB: db, P: p, ChannelID: cfg.ChannelID, SegSize: speed.SegmentSize, PartSize: speed.PartSize, Parallel: p.Slots(), Key: cfg.EncKey}
	fsys := &fusefs.FS{
		DB: db, Src: src, Opt: mo, ChannelID: cfg.ChannelID,
		Stage: filepath.Join(cfg.CacheDir, config.StageDirName), Ctx: fctx,
		Upload: func(ctx context.Context, local string, parent int64, name string) error {
			return transfer.UploadAt(ctx, env, local, parent, name)
		},
		Logf: func(format string, args ...any) { fmt.Fprintf(os.Stderr, format+"\n", args...) },
	}
	if err := fsys.Recover(); err != nil { // files written last time but not yet uploaded
		return fmt.Errorf("staging dir: %w", err)
	}
	srv, err := fusefs.Mount(folder, fsys)
	if err != nil {
		return fmt.Errorf("mount: %w", err)
	}
	// Remove the messages of deleted files in the background, sparing the
	// ones an open file still reads.
	statsDone := make(chan struct{})
	go func() {
		defer close(statsDone)
		stats.Run(fctx, stats.Path(dbPath), config.DefaultStatsEvery, func() stats.Snapshot { return collectStats(ca, src, p) })
	}()
	swept := make(chan struct{})
	go func() {
		defer close(swept)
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
	purged := make(chan struct{})
	go func() {
		defer close(purged)
		(&fsops.Purger{DB: db, Pool: p, ChannelID: cfg.ChannelID, InUse: src.InUse,
			OnRemoved: func(ids []int64) {
				ca.DropSegments(cfg.ChannelID, ids) // a deleted file's pinned blocks go with it
			},
		}).Run(fctx, config.DefaultPurgeEvery,
			func(err error) { fmt.Fprintf(os.Stderr, "background delete: %v\n", err) })
	}()
	fmt.Printf("mounted %s; Ctrl-C or `tgfuse umount %s` to stop\n", folder, folder)

	// SIGINT/SIGTERM: unmount, which ends srv.Wait. The kernel refuses while
	// a file is open, so keep trying for a while.
	go func() {
		<-ctx.Done()
		for i := 0; i < 50; i++ {
			if srv.Unmount() == nil {
				return
			}
			if i == 0 {
				fmt.Fprintln(os.Stderr, "waiting for open files to close...")
			}
			time.Sleep(200 * time.Millisecond)
		}
		fmt.Fprintln(os.Stderr, "could not unmount: close whatever uses the folder, or press Ctrl-C again to quit now and run `tgfuse umount` afterwards")
	}()
	srv.Wait()
	if n := fsys.Pending(); n > 0 {
		fmt.Fprintf(os.Stderr, "%d written file(s) not uploaded yet; they resume at the next mount\n", n)
	}
	cancelFetch()
	fsys.Wait()
	<-purged
	<-swept
	<-statsDone
	return nil
}

func newUmountCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "umount <folder>",
		Short: "Unmount a folder mounted by `tgfuse mount`",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			dir, err := filepath.Abs(args[0])
			if err != nil {
				return err
			}
			var cmds [][]string
			if runtime.GOOS == "darwin" {
				cmds = [][]string{{"umount", dir}}
			} else {
				cmds = [][]string{{"fusermount3", "-u", dir}, {"fusermount", "-u", dir}, {"umount", dir}}
			}
			var last error
			for _, c := range cmds {
				out, err := exec.Command(c[0], c[1:]...).CombinedOutput()
				if err == nil {
					return nil
				}
				last = fmt.Errorf("%s: %v: %s", c[0], err, out)
			}
			return last
		},
	}
}

// collectStats gathers what `tgfuse stats` shows.
func collectStats(ca *cache.Cache, src *reader.Source, p *pool.Pool) stats.Snapshot {
	cs, rs := ca.Stats(), src.Stats()
	s := stats.Snapshot{
		MemHits: cs.MemHits, DiskHits: cs.DiskHits, Misses: cs.Misses,
		MemBytes: cs.MemBytes, DiskBytes: cs.DiskBytes, PinnedBytes: cs.PinnedBytes, DiskErrors: cs.DiskErrors,
		Requests: rs.Requests, Hedged: rs.Hedged, HedgeWins: rs.HedgeWins,
		P95Ms:           float64(rs.P95) / float64(time.Millisecond),
		PrefetchStarted: rs.PrefetchStarted, PrefetchCancelled: rs.PrefetchCancelled,
	}
	for _, b := range p.Stats() {
		bs := stats.Bot{Index: b.Bot, State: "ok", Speed: b.Speed, Limit: b.Limit, Max: b.Max, Inflight: b.Inflight}
		switch b.State {
		case pool.Throttled:
			bs.State, bs.WaitSec = "throttled", b.Wait.Seconds()
		case pool.Dead:
			bs.State = "dead"
		}
		s.Bots = append(s.Bots, bs)
	}
	return s
}
