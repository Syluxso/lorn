// Command lorn is the ready-made Lorn program: the CLI, the HTTP API, and the MCP server.
//
// It is one host of Lorn's public API. It imports every driver, so config can name any of them.
// A program that embeds Lorn imports only the drivers it uses instead.
package main

import (
	"os"

	"github.com/Syluxso/lorn/internal/cli"
	_ "github.com/Syluxso/lorn/kafka"
	_ "github.com/Syluxso/lorn/postgres"
	_ "github.com/Syluxso/lorn/sqlite"
)

func main() {
	if err := cli.Execute(); err != nil {
		os.Exit(1)
	}
}
