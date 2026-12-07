package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/pnzxr/tgfuse/internal/fsops"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/progress"
	"github.com/pnzxr/tgfuse/internal/stats"
)

func newStatsCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "stats",
		Short: "Show a running mount's cache hits and misses, hedged reads and per-bot speed",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			dbPath, err := meta.DefaultPath()
			if err != nil {
				return err
			}
			ctx, stop := signalContext(cmd)
			defer stop()
			// Redraw every second until Ctrl-C; the first error ends it.
			t := time.NewTicker(time.Second)
			defer t.Stop()
			for {
				var out strings.Builder
				if err := showStats(&out, dbPath); err != nil {
					return err
				}
				fmt.Print("\x1b[H\x1b[2J" + out.String())
				select {
				case <-ctx.Done():
					return nil
				case <-t.C:
				}
			}
		},
	}
}

func showStats(w io.Writer, dbPath string) error {
	s, err := stats.Read(stats.Path(dbPath))
	if errors.Is(err, os.ErrNotExist) {
		return errors.New("no stats yet: run `tgfuse mount` first")
	}
	if err != nil {
		return err
	}
	// A running mount holds the lock; without it these are old numbers.
	unlock, err := fsops.LockMount(dbPath)
	running := errors.Is(err, fsops.ErrMounted)
	if err == nil {
		unlock()
	} else if !running {
		return err
	}
	age := time.Since(s.Updated).Round(time.Second)
	switch {
	case !running:
		fmt.Fprintf(w, "no mount is running; numbers from its last %s ago\n\n", age)
	case age > 5*time.Second:
		fmt.Fprintf(w, "warning: last update %s ago, the mount may be stuck\n\n", age)
	}
	fmt.Fprint(w, stats.Format(s))
	return nil
}

func newInfoCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "info",
		Short: "Show the total file count and size stored",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			db, err := meta.Open(cmd.Context(), "")
			if err != nil {
				return err
			}
			defer db.Close()
			files, err := db.FileCount(cmd.Context())
			if err != nil {
				return err
			}
			used, err := db.UsedBytes(cmd.Context())
			if err != nil {
				return err
			}
			fmt.Printf("files %d, total size %s\n", files, progress.Bytes(used))
			return nil
		},
	}
}
