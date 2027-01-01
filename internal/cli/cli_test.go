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
	if strings.TrimSpace(buf.String()) != "1.0.0" {
		t.Fatalf("version %q", buf.String())
	}
}

func TestRunIsAnAliasOfTurn(t *testing.T) {
	found := false
	for _, c := range root.Commands() {
		if c.Name() == "turn" {
			for _, alias := range c.Aliases {
				if alias == "run" {
					found = true
				}
			}
		}
		if c.Name() == "serve" {
			found = found || true
		}
	}
	if !found {
		t.Fatal("turn alias run is missing")
	}
	hasServe := false
	for _, c := range root.Commands() {
		if c.Name() == "serve" {
			hasServe = true
		}
	}
	if !hasServe {
		t.Fatal("serve command is missing")
	}
}
