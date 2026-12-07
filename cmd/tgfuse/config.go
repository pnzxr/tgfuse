package main

import (
	"fmt"
	"os"

	"github.com/pnzxr/tgfuse/internal/config"
)

// loadConfig is config.Load plus a warning on stderr if the file is readable
// by other users.
func loadConfig(path string) (*config.Config, error) {
	if w := config.PermWarning(path); w != "" {
		fmt.Fprintln(os.Stderr, w)
	}
	return config.Load(path)
}
