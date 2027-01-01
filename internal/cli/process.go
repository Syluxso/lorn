package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	"github.com/spf13/cobra"

	"github.com/Syluxso/lorn"
	"github.com/Syluxso/lorn/runtime"
)

var processCmd = &cobra.Command{
	Use:   "process",
	Short: "Run the optional queue processor until interrupted",
	RunE: func(cmd *cobra.Command, _ []string) error {
		configPath, _ := cmd.Flags().GetString("config")
		cfg, err := lorn.LoadConfig(configPath)
		if err != nil {
			return err
		}
		if runtime.Off(cfg) {
			fmt.Fprintln(os.Stderr, "processor off")
			return nil
		}
		proc, err := runtime.Start(cmd.Context(), cfg, nil)
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
		defer stop()
		err = proc.Run(ctx)
		if err == context.Canceled {
			return nil
		}
		return err
	},
}

func init() {
	processCmd.Flags().String("config", "", "path to lorn.yaml")
}
