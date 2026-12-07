package main

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/spf13/cobra"
)

// The child half: install the signal context, announce it, and, once the
// first signal has cancelled it, behave like a mount stuck in its graceful
// shutdown (open files that never close).
func TestMain(m *testing.M) {
	if os.Getenv("TGFUSE_SIGNAL_CHILD") == "1" {
		cmd := &cobra.Command{}
		cmd.SetContext(context.Background())
		ctx, stop := signalContext(cmd)
		defer stop()
		os.Stdout.WriteString("ready\n")
		<-ctx.Done()
		os.Stdout.WriteString("cancelled\n")
		select {} // shutdown that never finishes
	}
	os.Exit(m.Run())
}

func waitLine(t *testing.T, r *bufio.Reader, want string) {
	t.Helper()
	line := make(chan string, 1)
	go func() { s, _ := r.ReadString('\n'); line <- strings.TrimSpace(s) }()
	select {
	case got := <-line:
		if got != want {
			t.Fatalf("child said %q, want %q", got, want)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("child never said %q", want)
	}
}

// The first Ctrl-C starts a graceful shutdown that can hang (a file held open
// on the mount, a dead network). A second one must then end the process
// instead of being swallowed.
func TestSecondInterruptKillsAHungShutdown(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), "TGFUSE_SIGNAL_CHILD=1")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() { cmd.Process.Kill() }) // no-op once it has exited
	r := bufio.NewReader(out)

	waitLine(t, r, "ready")
	cmd.Process.Signal(syscall.SIGINT)
	waitLine(t, r, "cancelled")
	// "cancelled" is printed a moment before the handler is restored to the
	// default, so a signal sent at once can still be caught. A person's second
	// Ctrl-C comes later; send it again until the process is gone.
	deadline := time.After(5 * time.Second)
	for {
		cmd.Process.Signal(syscall.SIGINT)
		select {
		case <-done:
			return
		case <-time.After(100 * time.Millisecond):
		case <-deadline:
			t.Fatal("the second interrupt was swallowed; the process is still running")
		}
	}
}
