// Command lorn is the headless Go agent runtime.
//
// The main package lives in cmd/lorn so `go install` names the binary lorn.
package main

import (
	"os"

	"github.com/Syluxso/lorn/internal/cli"
)

func main() {
	if err := cli.Execute(); err != nil {
		os.Exit(1)
	}
}
