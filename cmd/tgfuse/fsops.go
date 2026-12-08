package main

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/fsops"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/progress"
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
	var recursive, yes bool
	cmd := &cobra.Command{
		Use:   "rm [-r] <remote path>",
		Short: "Delete a file or an empty directory (-r: a directory with everything in it); Telegram messages are removed in the background",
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
			var n int
			if recursive {
				isDir, files, size, err := fsops.TreeInfo(ctx, db, args[0])
				if err != nil {
					return err
				}
				if isDir && !yes {
					fmt.Printf("%s: %d file(s), %s. Deleting them cannot be undone. Continue? [y/N] ", args[0], files, progress.Bytes(size))
					line, _ := bufio.NewReader(cmd.InOrStdin()).ReadString('\n')
					if a := strings.ToLower(strings.TrimSpace(line)); a != "y" && a != "yes" {
						return errors.New("aborted, nothing deleted")
					}
				}
				n, err = fsops.RemoveAll(ctx, db, args[0])
				if err != nil {
					return err
				}
			} else {
				n, err = fsops.Remove(ctx, db, args[0])
				if errors.Is(err, meta.ErrNotEmpty) {
					err = fmt.Errorf("%w (use -r to delete it with everything inside)", err)
				}
				if err != nil {
					return err
				}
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
	cmd.Flags().BoolVarP(&recursive, "recursive", "r", false, "delete a directory together with everything inside it")
	cmd.Flags().BoolVarP(&yes, "yes", "y", false, "with -r: do not ask for confirmation")
	return cmd
}
