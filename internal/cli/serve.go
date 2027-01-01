package cli

import (
	"context"
	"log"
	"net/http"
	"os"

	"github.com/spf13/cobra"

	"github.com/Syluxso/lorn"
)

var serveCmd = &cobra.Command{
	Use:   "serve",
	Short: "Serve the HTTP API and MCP endpoint",
	RunE: func(cmd *cobra.Command, _ []string) error {
		configPath, _ := cmd.Flags().GetString("config")
		addr, _ := cmd.Flags().GetString("addr")
		rt, err := openRuntime(configPath)
		if err != nil {
			return err
		}
		mux := http.NewServeMux()
		mux.Handle("/mcp", rt.MCPHandler())
		mux.Handle("/", rt.HTTPHandler())
		log.Printf("lorn listening on %s", addr)
		return rt.HTTPServer(addr, mux).ListenAndServe()
	},
}

var mcpCmd = &cobra.Command{
	Use:   "mcp",
	Short: "Serve MCP on stdin and stdout",
	RunE: func(cmd *cobra.Command, _ []string) error {
		configPath, _ := cmd.Flags().GetString("config")
		rt, err := openRuntime(configPath)
		if err != nil {
			return err
		}
		defer rt.Close()
		return rt.ServeMCP(cmd.Context(), os.Stdin, os.Stdout)
	},
}

func init() {
	serveCmd.Flags().String("config", "", "path to lorn.yaml")
	serveCmd.Flags().String("addr", ":8080", "listen address")
	mcpCmd.Flags().String("config", "", "path to lorn.yaml")
}

func openRuntime(configPath string) (*lorn.Runtime, error) {
	cfg, err := lorn.LoadConfig(configPath)
	if err != nil {
		return nil, err
	}
	return lorn.Open(context.Background(), cfg, nil)
}
