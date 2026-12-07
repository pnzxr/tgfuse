package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/ncdu"
)

func newNcduCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "ncdu [path]",
		Short: "Browse what takes space, like ncdu (reads the database only)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := signalContext(cmd)
			defer stop()
			db, err := meta.Open(ctx, "")
			if err != nil {
				return err
			}
			defer db.Close()
			root, err := ncdu.Build(ctx, db)
			if err != nil {
				return err
			}
			start := root
			if len(args) == 1 {
				if start = root.Find(args[0]); start == nil || !start.IsDir {
					return fmt.Errorf("%q is not a directory in the library", args[0])
				}
			}
			if !ncdu.IsTerminal(int(os.Stdout.Fd())) || !ncdu.IsTerminal(int(os.Stdin.Fd())) {
				ncdu.Print(os.Stdout, start)
				return nil
			}
			return ncdu.Browse(ctx, start)
		},
	}
}
