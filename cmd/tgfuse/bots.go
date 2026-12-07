package main

import (
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/spf13/cobra"

	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/tg"
)

func newBotsCmd(cfgPath *string) *cobra.Command {
	cmd := &cobra.Command{Use: "bots", Short: "Manage and check the configured bots"}
	cmd.AddCommand(&cobra.Command{
		Use:   "test",
		Short: "Log in every bot, then upload, read back (cross-bot) and delete a small segment",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := signalContext(cmd)
			defer stop()
			cfg, err := loadConfig(*cfgPath)
			if err != nil {
				return err
			}
			speed, err := config.DefaultSpeed()
			if err != nil {
				return err
			}
			dir, err := tg.DefaultSessionDir()
			if err != nil {
				return err
			}

			var floods atomic.Int64
			ts := make([]tg.Transport, 0, len(cfg.Bots))
			failed := 0
			for i, bot := range cfg.Bots {
				t, err := tg.OpenBot(ctx, tg.BotParams{
					Index: i, Token: bot.Token, APIID: cfg.APIID, APIHash: cfg.APIHash,
					ChannelID: cfg.ChannelID, Conns: speed.ConnsPerBot, Inflight: speed.InflightPerConn,
					PartSize: int(speed.PartSize), SessionDir: dir,
					OnFlood: func(int, time.Duration) { floods.Add(1) },
				})
				if err != nil {
					fmt.Printf("bot %d: FAIL login: %v\n", i, err)
					failed++
					continue
				}
				defer t.Close()
				ts = append(ts, t)
			}
			if len(ts) > 0 {
				for i, r := range tg.CheckBots(ctx, ts, speed.PartSize) {
					if r.Err != nil {
						fmt.Printf("bot %d: FAIL %v\n", i, r.Err)
						failed++
						continue
					}
					fmt.Printf("bot %d: ok  upload %s, read %d bytes in %s\n", i,
						r.Upload.Round(time.Millisecond), r.Verified, r.Read.Round(time.Millisecond))
				}
			}
			if n := floods.Load(); n > 0 {
				fmt.Fprintf(os.Stderr, "note: %d FLOOD_WAIT responses seen\n", n)
			}
			if failed > 0 {
				return fmt.Errorf("%d of %d bots failed", failed, len(cfg.Bots))
			}
			return nil
		},
	})
	return cmd
}
