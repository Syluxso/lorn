package cli

import (
	"context"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/Syluxso/lorn"
)

var cancelCmd = &cobra.Command{
	Use:   "cancel",
	Short: "Cancel a queued or running invocation and its children",
	RunE: func(cmd *cobra.Command, _ []string) error {
		configPath, _ := cmd.Flags().GetString("config")
		id, _ := cmd.Flags().GetString("id")
		if id == "" {
			return fmt.Errorf("lorn: cancel needs --id")
		}
		rt, err := openRuntime(configPath)
		if err != nil {
			return err
		}
		defer rt.Close()
		if err := rt.Cancel(context.Background(), lorn.Scope{}, id); err != nil {
			return err
		}
		fmt.Printf("%s cancelled\n", id)
		return nil
	},
}

var conversationsCmd = &cobra.Command{
	Use:   "conversations",
	Short: "List, rename or delete conversations",
	RunE: func(cmd *cobra.Command, _ []string) error {
		configPath, _ := cmd.Flags().GetString("config")
		rt, err := openRuntime(configPath)
		if err != nil {
			return err
		}
		defer rt.Close()
		list, err := rt.Conversations(context.Background(), lorn.Scope{})
		if err != nil {
			return err
		}
		for _, c := range list {
			fmt.Printf("%s\t%s\t%s\n", c.ID, c.UpdatedAt.Format(time.RFC3339), c.Title)
		}
		return nil
	},
}

var conversationRenameCmd = &cobra.Command{
	Use:   "rename",
	Short: "Set a conversation's title",
	RunE: func(cmd *cobra.Command, _ []string) error {
		configPath, _ := cmd.Flags().GetString("config")
		id, _ := cmd.Flags().GetString("id")
		title, _ := cmd.Flags().GetString("title")
		if id == "" {
			return fmt.Errorf("lorn: rename needs --id")
		}
		rt, err := openRuntime(configPath)
		if err != nil {
			return err
		}
		defer rt.Close()
		if err := rt.RenameConversation(context.Background(), lorn.Scope{}, id, title); err != nil {
			return err
		}
		fmt.Printf("%s renamed\n", id)
		return nil
	},
}

var conversationDeleteCmd = &cobra.Command{
	Use:   "delete",
	Short: "Delete a conversation and its stored history",
	RunE: func(cmd *cobra.Command, _ []string) error {
		configPath, _ := cmd.Flags().GetString("config")
		id, _ := cmd.Flags().GetString("id")
		if id == "" {
			return fmt.Errorf("lorn: delete needs --id")
		}
		rt, err := openRuntime(configPath)
		if err != nil {
			return err
		}
		defer rt.Close()
		if err := rt.DeleteConversation(context.Background(), lorn.Scope{}, id); err != nil {
			return err
		}
		fmt.Printf("%s deleted\n", id)
		return nil
	},
}

func init() {
	cancelCmd.Flags().String("config", "", "path to lorn.yaml")
	cancelCmd.Flags().String("id", "", "invocation id")
	conversationsCmd.PersistentFlags().String("config", "", "path to lorn.yaml")
	conversationRenameCmd.Flags().String("id", "", "conversation id")
	conversationRenameCmd.Flags().String("title", "", "new title")
	conversationDeleteCmd.Flags().String("id", "", "conversation id")
	conversationsCmd.AddCommand(conversationRenameCmd, conversationDeleteCmd)
}
