package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"

	"github.com/spf13/cobra"

	"github.com/Syluxso/lorn"
)

var processCmd = &cobra.Command{
	Use:   "runtime",
	Short: "Run the configured queue processor until interrupted",
	RunE: func(cmd *cobra.Command, _ []string) error {
		configPath, _ := cmd.Flags().GetString("config")
		cfg, err := lorn.LoadConfig(configPath)
		if err != nil {
			return err
		}
		switch strings.ToLower(strings.TrimSpace(cfg.Runtime.Driver)) {
		case "", "none":
			fmt.Fprintln(os.Stderr, "runtime off")
			return nil
		}
		proc, err := lorn.StartWorker(cmd.Context(), cfg, nil)
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
		defer stop()
		err = proc.Run(ctx)
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	},
}

func init() {
	processCmd.Flags().String("config", "", "path to lorn.yaml")
}
