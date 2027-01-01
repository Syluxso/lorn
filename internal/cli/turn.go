package cli

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/Syluxso/lorn"
)

var turnCmd = &cobra.Command{
	Use:     "turn",
	Aliases: []string{"run"},
	Short:   "Submit one turn",
	RunE: func(cmd *cobra.Command, _ []string) error {
		configPath, _ := cmd.Flags().GetString("config")
		input, _ := cmd.Flags().GetString("input")
		name, _ := cmd.Flags().GetString("turn")
		model, _ := cmd.Flags().GetString("model")
		trace, _ := cmd.Flags().GetBool("trace")

		rt, err := openRuntime(configPath)
		if err != nil {
			return err
		}
		ctx := context.Background()
		id, err := rt.Submit(ctx, lorn.SubmitRequest{Turn: name, Input: input, Model: model})
		if err != nil {
			return err
		}
		if err := rt.Drain(ctx); err != nil {
			return err
		}
		got, err := rt.Get(ctx, id)
		if err != nil {
			return err
		}
		fmt.Printf("%s %s\n", got.ID, got.Status)
		for _, step := range got.Steps {
			fmt.Printf("%d %s %s\n", step.Seq, step.Model, step.Content)
		}
		if trace {
			tr, err := rt.Trace(ctx, id)
			if err != nil {
				return err
			}
			fmt.Printf("run %s\n", tr.RunID)
		}
		return nil
	},
}

func init() {
	turnCmd.Flags().String("config", "", "path to lorn.yaml")
	turnCmd.Flags().String("input", "", "user input")
	turnCmd.Flags().String("turn", "agent", "turn name from config")
	turnCmd.Flags().String("model", "", "optional model override for this turn")
	turnCmd.Flags().Bool("trace", false, "print the internal run id")
}
