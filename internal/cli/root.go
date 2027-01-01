// Package cli wires the cobra commands.
package cli

import (
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/Syluxso/lorn"
)

// Version is the build shown by lorn --version.
var Version = lorn.Version

type silent int

func (silent) Error() string { return "" }

func exitSilent() error { return silent(1) }

var root = &cobra.Command{
	Use:           "lorn",
	Short:         "Headless, async Go agent runtime",
	Version:       Version,
	SilenceUsage:  true,
	SilenceErrors: true,
}

func init() {
	root.SetVersionTemplate(Version + "\n")
	root.CompletionOptions.DisableDefaultCmd = true
	root.AddCommand(turnCmd, runCmd, enqueueCmd, serveCmd, mcpCmd, processCmd, cancelCmd, conversationsCmd)
}

// Execute runs the root command.
func Execute() error {
	if err := root.Execute(); err != nil {
		var code silent
		if errors.As(err, &code) {
			return err
		}
		fmt.Fprintln(os.Stderr, "error:", err)
		return err
	}
	return nil
}
