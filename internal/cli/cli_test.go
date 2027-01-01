package cli

import (
	"bytes"
	"strings"
	"testing"
)

func TestVersion(t *testing.T) {
	buf := &bytes.Buffer{}
	root.SetOut(buf)
	root.SetErr(buf)
	root.SetArgs([]string{"--version"})
	t.Cleanup(func() { root.SetArgs(nil) })
	if err := root.Execute(); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(buf.String()) != "0.3.0" {
		t.Fatalf("version %q", buf.String())
	}
}

func TestRunAndServeAreCommands(t *testing.T) {
	names := map[string]bool{}
	for _, c := range root.Commands() {
		names[c.Name()] = true
	}
	if !names["run"] || !names["serve"] || !names["invocation"] || !names["enqueue"] || !names["runtime"] {
		t.Fatalf("commands %v", names)
	}
}
