package tg

import (
	"context"
	"errors"
	"testing"
)

func TestCheckBots(t *testing.T) {
	ch := NewMockChannel()
	bots := []*MockBot{ch.NewBot(testPart), ch.NewBot(testPart), ch.NewBot(testPart)}
	ts := []Transport{bots[0], bots[1], bots[2]}

	for i, r := range CheckBots(context.Background(), ts, testPart) {
		if r.Err != nil || r.Verified != 3*testPart+testPart/2 {
			t.Fatalf("bot %d: %+v", i, r)
		}
	}
	if len(ch.segs) != 0 {
		t.Fatalf("%d segments left behind", len(ch.segs))
	}

	// A dead bot is reported, the others still pass and read each other's data.
	bots[1].SetDead(true)
	res := CheckBots(context.Background(), ts, testPart)
	if !errors.Is(res[1].Err, ErrBotDead) || res[0].Err != nil || res[2].Err != nil {
		t.Fatalf("results: %+v", res)
	}
	if len(ch.segs) != 0 {
		t.Fatalf("%d segments left behind", len(ch.segs))
	}
}

func TestCheckBotsSingle(t *testing.T) {
	ts := []Transport{NewMockChannel().NewBot(testPart)}
	if r := CheckBots(context.Background(), ts, testPart)[0]; r.Err != nil {
		t.Fatal(r.Err)
	}
}
