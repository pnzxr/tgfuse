package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"
)

// signalContext is cmd's context cancelled by SIGINT/SIGTERM.
func signalContext(cmd *cobra.Command) (context.Context, context.CancelFunc) {
	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
	// NotifyContext keeps catching signals until stop is called, so after the
	// first one a graceful shutdown that hangs (a file held open on the mount,
	// a dead network) could not be interrupted. Restore the default handling:
	// the second Ctrl-C ends the process.
	go func() { <-ctx.Done(); stop() }()
	return ctx, stop
}
