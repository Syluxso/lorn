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
	name, _ := cmd.Flags().GetString("invocation")
	if cmd.Flags().Changed("run") && !cmd.Flags().Changed("invocation") {
		name, _ = cmd.Flags().GetString("run")
	}
	model, _ := cmd.Flags().GetString("model")
	envelope, _ := cmd.Flags().GetString("mode")
	contextFlag, _ := cmd.Flags().GetString("context")
	withContext, err := lorn.ParseContextFlag(contextFlag)
	if err != nil {
		return err
	}
	maxLoops, _ := cmd.Flags().GetInt("max-loops")
	toolPolicy, _ := cmd.Flags().GetString("tool-policy")
	compression, _ := cmd.Flags().GetString("compression")
	compressionLimit, _ := cmd.Flags().GetInt("compression-limit")
	usageDriver, _ := cmd.Flags().GetString("usage")
	entityID, _ := cmd.Flags().GetString("entity")
	parentID, _ := cmd.Flags().GetString("parent")
	parentType, _ := cmd.Flags().GetString("parent-type")
	inheritFlag, _ := cmd.Flags().GetString("inherit-context")
	inherit, err := lorn.ParseContextFlag(inheritFlag)
	if err != nil {
		return err
	}
	waitFlag, _ := cmd.Flags().GetString("wait")
	wait, err := lorn.ParseContextFlag(waitFlag)
	if err != nil {
		return err
	}
	trace, _ := cmd.Flags().GetBool("trace")
	conversation, _ := cmd.Flags().GetString("conversation")
	if !cmd.Flags().Changed("conversation") {
		conversation = name
	}
	waitForResult := cmd.Name() != "enqueue"
	return runTurn(configPath, input, name, model, envelope, withContext, maxLoops, toolPolicy, compression, compressionLimit, usageDriver, entityID, parentID, parentType, inherit, wait, trace, conversation, waitForResult)
}

func runTurn(configPath, input, name, model, mode string, withContext *bool, maxLoops int, toolPolicy, compression string, compressionLimit int, usageDriver, entityID, parentID, parentType string, inherit, wait *bool, trace bool, conversation string, waitForResult bool) error {
	rt, err := openRuntime(configPath)
	if err != nil {
		return err
	}
	defer rt.Close()
	ctx := context.Background()
	id, err := rt.Enqueue(ctx, lorn.EnqueueRequest{Invocation: name, Input: input, Model: model, Mode: mode, Context: withContext, MaxLoops: maxLoops, ToolPolicy: toolPolicy, Compression: compression, CompressionLimit: compressionLimit, Usage: usageDriver, EntityID: entityID, ParentID: parentID, ParentType: parentType, InheritContext: inherit, Wait: wait, ConversationID: conversation})
	if err != nil {
		return err
	}
	if !waitForResult {
		fmt.Println(id)
		return nil
	}
	if err := rt.Await(ctx, lorn.Scope{}, id); err != nil {
		return err
	}
	got, err := rt.Get(ctx, lorn.Scope{}, id)
	if err != nil {
		return err
	}
	fmt.Printf("%s %s\n", got.ID, got.Status)
	for _, step := range got.Steps {
		fmt.Printf("%d %s %s\n", step.Seq, step.Model, step.Content)
	}
	if trace {
		tr, err := rt.Trace(ctx, lorn.Scope{}, id)
		if err != nil {
			return err
		}
		fmt.Printf("run %s\n", tr.RunID)
	}
	return nil
}

var turnCmd = &cobra.Command{
	Use:   "invocation",
	Short: "Enqueue one invocation and wait",
	RunE:  submitTurn,
}

var runCmd = &cobra.Command{
	Use:   "run",
	Short: "Enqueue one invocation and wait",
	RunE:  submitTurn,
}

var enqueueCmd = &cobra.Command{
	Use:   "enqueue",
	Short: "Enqueue one invocation and print the id",
	RunE:  submitTurn,
}

func init() {
	for _, cmd := range []*cobra.Command{turnCmd, runCmd, enqueueCmd} {
		cmd.Flags().String("config", "", "path to lorn.yaml")
		cmd.Flags().String("input", "", "user input")
		cmd.Flags().String("invocation", "agent", "invocation name from config")
		cmd.Flags().String("run", "", "invocation name from config")
		cmd.Flags().String("model", "", "optional model override for this invocation")
		cmd.Flags().String("mode", "", "preset: chat, judge, servitor, or blind")
		cmd.Flags().String("context", "", "true or false; empty keeps the mode default")
		cmd.Flags().Int("max-loops", 0, "model-call cap when a tool policy is on; 0 keeps the config value")
		cmd.Flags().String("tool-policy", "", "none, auto, required, sequential, or parallel")
		cmd.Flags().String("compression", "", "none, window, or a registered name")
		cmd.Flags().Int("compression-limit", 0, "message count that starts compression; 0 keeps config")
		cmd.Flags().String("usage", "", "none, provider, estimate, or a registered counter")
		cmd.Flags().String("entity", "", "optional owner entity id")
		cmd.Flags().String("parent", "", "parent invocation id")
		cmd.Flags().String("parent-type", "", "parent type; invocation when parent is set and this is empty")
		cmd.Flags().String("inherit-context", "", "true starts from the parent messages")
		cmd.Flags().String("wait", "", "true runs this child before the caller continues")
		cmd.Flags().Bool("trace", false, "print the internal run id")
		cmd.Flags().String("conversation", "", "conversation id; empty uses the invocation name")
	}
}
