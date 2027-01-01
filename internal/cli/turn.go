package cli

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/Syluxso/lorn"
)

func submitTurn(cmd *cobra.Command, _ []string) error {
	configPath, _ := cmd.Flags().GetString("config")
	input, _ := cmd.Flags().GetString("input")
	name, _ := cmd.Flags().GetString("turn")
	if cmd.Flags().Changed("run") && !cmd.Flags().Changed("turn") {
		name, _ = cmd.Flags().GetString("run")
	}
	model, _ := cmd.Flags().GetString("model")
	envelope, _ := cmd.Flags().GetString("envelope")
	contextFlag, _ := cmd.Flags().GetString("context")
	withContext, err := lorn.ParseContextFlag(contextFlag)
	if err != nil {
		return err
	}
	maxLoops, _ := cmd.Flags().GetInt("max-loops")
	toolMode, _ := cmd.Flags().GetString("tool-mode")
	trace, _ := cmd.Flags().GetBool("trace")
	return runTurn(configPath, input, name, model, envelope, withContext, maxLoops, toolMode, trace)
}

func runTurn(configPath, input, name, model, envelope string, withContext *bool, maxLoops int, toolMode string, trace bool) error {

	rt, err := openRuntime(configPath)
	if err != nil {
		return err
	}
	ctx := context.Background()
	id, err := rt.Submit(ctx, lorn.SubmitRequest{Turn: name, Input: input, Model: model, Envelope: envelope, Context: withContext, MaxLoops: maxLoops, ToolMode: toolMode})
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
}

var turnCmd = &cobra.Command{
	Use:   "turn",
	Short: "Submit one turn",
	RunE:  submitTurn,
}

var runCmd = &cobra.Command{
	Use:   "run",
	Short: "Submit one turn",
	RunE:  submitTurn,
}

func init() {
	for _, cmd := range []*cobra.Command{turnCmd, runCmd} {
		cmd.Flags().String("config", "", "path to lorn.yaml")
		cmd.Flags().String("input", "", "user input")
		cmd.Flags().String("turn", "agent", "turn name from config")
		cmd.Flags().String("run", "", "turn name from config")
		cmd.Flags().String("model", "", "optional model override for this turn")
		cmd.Flags().String("envelope", "", "preset: chat, judge, servitor, or blind")
		cmd.Flags().String("context", "", "true or false; empty keeps the envelope default")
		cmd.Flags().Int("max-loops", 0, "model-call cap when a tool mode is on; 0 keeps the config value")
		cmd.Flags().String("tool-mode", "", "none, auto, required, sequential, or parallel")
		cmd.Flags().Bool("trace", false, "print the internal run id")
	}
}
