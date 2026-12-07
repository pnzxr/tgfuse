package main

import (
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/fsops"
	"github.com/pnzxr/tgfuse/internal/meta"
)

func newMkdirCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "mkdir <remote path>",
		Short: "Create a directory (and missing parents); database only",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			db, err := meta.Open(cmd.Context(), "")
			if err != nil {
				return err
			}
			defer db.Close()
			return fsops.Mkdir(cmd.Context(), db, args[0])
		},
	}
}

func newMvCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "mv <old> <new>",
		Short: "Rename or move a file or directory; database only",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			db, err := meta.Open(cmd.Context(), "")
			if err != nil {
				return err
			}
			defer db.Close()
			return fsops.Move(cmd.Context(), db, args[0], args[1])
		},
	}
}

func newRmCmd(cfgPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "rm <remote path>",
		Short: "Delete a file (or empty directory); its Telegram messages are removed in the background",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := signalContext(cmd)
			defer stop()
			dbPath, err := meta.DefaultPath()
			if err != nil {
				return err
			}
			db, err := meta.Open(ctx, dbPath)
			if err != nil {
				return err
			}
			defer db.Close()
			// The file is gone from the database, and so from any mount, from here on.
			n, err := fsops.Remove(ctx, db, args[0])
			if err != nil {
				return err
			}
			fmt.Printf("removed %s (%d message(s) queued for deletion)\n", args[0], n)

			// A running mount knows which files are open and removes the
			// messages itself once they are closed. Without one, do it now.
			unlock, err := fsops.LockMount(dbPath)
			if errors.Is(err, fsops.ErrMounted) {
				fmt.Println("a mount is running: it will remove the messages in the background")
				return nil
			}
			if err != nil {
				return err
			}
			defer unlock()
			cfg, err := loadConfig(*cfgPath)
			if err != nil {
				return err
			}
			speed, err := config.DefaultSpeed()
			if err != nil {
				return err
			}
			p, closePool, err := openPool(ctx, cfg, speed)
			if err != nil {
				return err
			}
			defer closePool()
			done, err := (&fsops.Purger{DB: db, Pool: p, ChannelID: cfg.ChannelID}).Once(ctx)
			fmt.Printf("removed %d message(s) from Telegram\n", done)
			if err != nil {
				// The delete itself succeeded; what is left is retried by the next rm or mount.
				fmt.Fprintf(os.Stderr, "warning: some messages remain queued: %v\n", err)
			}
			return nil
		},
	}
}
