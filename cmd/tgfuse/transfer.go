package main

import (
	"context"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/progress"
	"github.com/pnzxr/tgfuse/internal/transfer"
)

func newUploadCmd(cfgPath *string) *cobra.Command {
	var parallel int
	cmd := &cobra.Command{
		Use:   "upload <local file or folder> <remote path>",
		Short: "Upload a file or a whole folder (resumable, segments spread over all bots)",
		Long: "Upload a file, or every file in a folder (keeping its sub-folders) into the remote folder.\n" +
			"A folder upload sends several files at once (-j) and skips files that are already stored.",
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if parallel < 1 || parallel > config.MaxUploadFiles {
				return fmt.Errorf("-j must be between 1 and %d", config.MaxUploadFiles)
			}
			st, err := os.Stat(args[0])
			if err != nil {
				return err
			}
			if !st.IsDir() {
				return runTransfer(cmd, *cfgPath, "uploaded", func(ctx context.Context, e *transfer.Env) error {
					return transfer.Upload(ctx, e, args[0], args[1])
				})
			}
			var res transfer.Result
			err = runTransfer(cmd, *cfgPath, "uploaded", func(ctx context.Context, e *transfer.Env) (err error) {
				res, err = transfer.UploadDir(ctx, e, args[0], args[1], parallel)
				return err
			})
			if n := len(res.Existing); n > 0 {
				fmt.Printf("%d files were already stored and were skipped\n", n)
			}
			for _, name := range res.Ignored {
				fmt.Printf("skipped (not a regular file): %s\n", name)
			}
			return err
		},
	}
	cmd.Flags().IntVarP(&parallel, "parallel", "j", config.DefaultUploadFiles, "files of a folder to upload at the same time")
	return cmd
}

func newDownloadCmd(cfgPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "download <remote path> <local file>",
		Short: "Download a file with all bots (resumes a partial output, verifies SHA-256)",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runTransfer(cmd, *cfgPath, "downloaded", func(ctx context.Context, e *transfer.Env) error {
				return transfer.Download(ctx, e, args[0], args[1])
			})
		},
	}
}

// runTransfer wires config, DB and all bots into a pool, runs fn and prints
// progress, MB/s and each bot's speed.
func runTransfer(cmd *cobra.Command, cfgPath, verb string, fn func(context.Context, *transfer.Env) error) error {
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
	db, err := meta.Open(ctx, "")
	if err != nil {
		return err
	}
	defer db.Close()

	p, closePool, err := openPool(ctx, cfg, speed)
	if err != nil {
		return err
	}
	defer closePool()

	tr := progress.NewTracker(nil)
	st, _ := os.Stdout.Stat()
	rep := &progress.Reporter{T: tr, W: os.Stdout, TTY: st != nil && st.Mode()&os.ModeCharDevice != 0}
	rctx, stopRep := context.WithCancel(context.Background())
	repDone := make(chan struct{})
	go func() { rep.Run(rctx); close(repDone) }()

	e := &transfer.Env{
		DB: db, P: p, ChannelID: cfg.ChannelID, SegSize: speed.SegmentSize,
		PartSize: speed.PartSize, Parallel: p.Slots(), Key: cfg.EncKey,
		Progress: tr.SetBytes, Segments: tr.SetSegments,
	}
	err = fn(ctx, e)
	stopRep()
	<-repDone
	if err != nil {
		return err
	}
	fmt.Println(progress.Summary(verb, tr.Snapshot()))
	return nil
}
