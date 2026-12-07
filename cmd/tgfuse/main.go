// Command tgfuse is a FUSE filesystem backed by Telegram.
//
// Subcommands (mount, upload, download, ...) are added in later steps. For
// now, running the bare binary loads and validates the configuration.
package main

import (
	"fmt"
	"os"
	"runtime/debug"

	"github.com/spf13/cobra"

	"github.com/pnzxr/tgfuse/internal/config"
)

func main() {
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(config.DefaultMemoryLimit)
	}
	if err := newRootCmd().Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "tgfuse: %v\n", err)
		os.Exit(1)
	}
}

func newRootCmd() *cobra.Command {
	var cfgPath string

	cmd := &cobra.Command{
		Use:   "tgfuse",
		Short: "A FUSE filesystem backed by Telegram",
		Args:  cobra.NoArgs,
		// SilenceUsage suppresses the usage dump on errors: the message
		// printed by main already says what went wrong.
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfig(cfgPath)
			if err != nil {
				return err
			}
			// No secrets: only counts and IDs, never tokens or hashes.
			fmt.Printf("config OK: channel %d, %d bot(s), cache dir %s\n",
				cfg.ChannelID, len(cfg.Bots), cfg.CacheDir)
			return nil
		},
	}

	cmd.PersistentFlags().StringVarP(&cfgPath, "config", "c", "tgfuse.toml",
		"path to the TOML config file")
	cmd.AddCommand(newBotsCmd(&cfgPath), newUploadCmd(&cfgPath), newDownloadCmd(&cfgPath), newMountCmd(&cfgPath), newServeCmd(&cfgPath), newUmountCmd(),
		newMkdirCmd(), newMvCmd(), newRmCmd(&cfgPath), newStatsCmd(), newInfoCmd(), newNcduCmd())
	return cmd
}
