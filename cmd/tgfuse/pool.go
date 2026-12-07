package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/pool"
	"github.com/pnzxr/tgfuse/internal/tg"
)

// openPool logs in every configured bot at once and returns a pool over them.
// A bot that fails to log in is reported and stays in the list as dead, so
// bot numbers match the config. The returned func closes the pool, then the bots.
func openPool(ctx context.Context, cfg *config.Config, speed config.Speed) (*pool.Pool, func(), error) {
	dir, err := tg.DefaultSessionDir()
	if err != nil {
		return nil, nil, err
	}
	// Absorbed FLOOD_WAITs reach the pool through this; it is set below.
	var pl atomic.Pointer[pool.Pool]
	onFlood := func(bot int, wait time.Duration) {
		if p := pl.Load(); p != nil {
			p.NoteFlood(bot, wait)
		}
	}
	ts := make([]tg.Transport, len(cfg.Bots))
	var wg sync.WaitGroup
	for i, b := range cfg.Bots {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t, err := tg.OpenBot(ctx, tg.BotParams{
				Index: i, Token: b.Token, APIID: cfg.APIID, APIHash: cfg.APIHash,
				ChannelID: cfg.ChannelID, Conns: speed.ConnsPerBot, Inflight: speed.InflightPerConn,
				PartSize: int(speed.PartSize), SessionDir: dir, OnFlood: onFlood,
			})
			if err != nil {
				fmt.Fprintf(os.Stderr, "bot %d: login failed, continuing without it: %v\n", i, err)
				return
			}
			ts[i] = tg.Limit(t, int64(cfg.MaxSpeed*(1<<20)))
		}()
	}
	wg.Wait()
	closeBots := func() {
		for _, t := range ts {
			if t != nil {
				t.Close()
			}
		}
	}
	if err := ctx.Err(); err != nil {
		closeBots()
		return nil, nil, err
	}
	p, err := pool.New(ts, pool.Options{MaxInflight: speed.ConnsPerBot * speed.InflightPerConn, FloodFactor: speed.FloodWaitBackoff})
	if err != nil {
		closeBots()
		return nil, nil, err
	}
	pl.Store(p)
	return p, func() { p.Close(); closeBots() }, nil
}
