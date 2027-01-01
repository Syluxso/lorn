package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/Syluxso/lorn/sqlite"
)

func TestCancelAndConversationsAreCommands(t *testing.T) {
	names := map[string]bool{}
	for _, c := range root.Commands() {
		names[c.Name()] = true
		if c.Name() == "conversations" {
			for _, sub := range c.Commands() {
				names["conversations "+sub.Name()] = true
			}
		}
	}
	for _, want := range []string{"cancel", "conversations", "conversations rename", "conversations delete"} {
		if !names[want] {
			t.Fatalf("no %q command in %v", want, names)
		}
	}
}

func TestCancelCommandNeedsAKnownID(t *testing.T) {
	dir := t.TempDir()
	cfg := filepath.Join(dir, "lorn.yaml")
	body := "async:\n  driver: sqlite\n  dsn: " + filepath.ToSlash(filepath.Join(dir, "a.db")) +
		"\nmemory:\n  driver: sqlite\n  dsn: " + filepath.ToSlash(filepath.Join(dir, "m.db")) + "\n"
	if err := os.WriteFile(cfg, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.SetArgs(nil) })

	root.SetArgs([]string{"cancel", "--config", cfg})
	if err := root.Execute(); err == nil || !strings.Contains(err.Error(), "--id") {
		t.Fatalf("cancel without id: %v", err)
	}
	root.SetArgs([]string{"cancel", "--config", cfg, "--id", "missing"})
	if err := root.Execute(); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("cancel unknown: %v", err)
	}
	root.SetArgs([]string{"conversations", "--config", cfg})
	if err := root.Execute(); err != nil {
		t.Fatalf("conversations: %v", err)
	}
}
