package boundary

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const mod = "github.com/Syluxso/lorn"

// heavy are the packages an embedding program must not compile unless it imports their driver.
var heavy = []string{
	"github.com/twmb/franz-go",
	"github.com/jackc/pgx",
	"modernc.org/sqlite",
	mod + "/sqlite",
	mod + "/postgres",
	mod + "/kafka",
}

func goList(t *testing.T, format string, pkgs ...string) []string {
	t.Helper()
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go is not on PATH")
	}
	args := append([]string{"list", "-f", format}, pkgs...)
	cmd := exec.Command("go", args...)
	cmd.Dir = filepath.Join("..", "..")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, out)
	}
	return strings.Fields(string(out))
}

func deps(t *testing.T, pkg string) []string {
	t.Helper()
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go is not on PATH")
	}
	cmd := exec.Command("go", "list", "-deps", "-f", "{{.ImportPath}}", pkg)
	cmd.Dir = filepath.Join("..", "..")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps %s: %v\n%s", pkg, err, out)
	}
	return strings.Fields(string(out))
}

func hasPrefix(list []string, prefix string) string {
	for _, p := range list {
		if p == prefix || strings.HasPrefix(p, prefix+"/") {
			return p
		}
	}
	return ""
}

func TestFacadeImportsNoStorageDriver(t *testing.T) {
	for _, pkg := range []string{mod, mod + "/core", mod + "/llm", mod + "/tools"} {
		list := deps(t, pkg)
		for _, h := range heavy {
			if got := hasPrefix(list, h); got != "" {
				t.Errorf("%s depends on %s", pkg, got)
			}
		}
	}
}

func TestCoreImportsOnlyTheStandardLibrary(t *testing.T) {
	for _, p := range deps(t, mod+"/core") {
		if p == mod+"/core" {
			continue
		}
		if first := strings.SplitN(p, "/", 2)[0]; strings.Contains(first, ".") {
			t.Errorf("core depends on %s", p)
		}
	}
}

func TestEmbedCompilesOnlyItsDriver(t *testing.T) {
	list := deps(t, mod+"/examples/embed")
	for _, h := range []string{"github.com/twmb/franz-go", "github.com/jackc/pgx", mod + "/kafka", mod + "/postgres"} {
		if got := hasPrefix(list, h); got != "" {
			t.Errorf("examples/embed depends on %s", got)
		}
	}
	if hasPrefix(list, mod+"/sqlite") == "" {
		t.Error("examples/embed should compile the sqlite driver it imports")
	}
}

func TestCmdUsesOnlyTheCLIInternally(t *testing.T) {
	for _, line := range goList(t, `{{range .Imports}}{{.}} {{end}}`, mod+"/cmd/...") {
		if strings.HasPrefix(line, mod+"/internal/") && line != mod+"/internal/cli" {
			t.Errorf("cmd imports %s", line)
		}
	}
}

// LORN-77: the root module's own requirements never mention Kafka or Postgres, so a
// program that embeds Lorn with SQLite has neither in its go.mod or go.sum.
func TestRootModuleHasNoKafkaOrPostgres(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go is not on PATH")
	}
	cmd := exec.Command("go", "list", "-m", "all")
	cmd.Dir = filepath.Join("..", "..")
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -m all: %v\n%s", err, out)
	}
	for _, line := range strings.Split(string(out), "\n") {
		for _, h := range []string{"github.com/twmb/franz-go", "github.com/jackc/pgx", mod + "/kafka", mod + "/postgres"} {
			if strings.HasPrefix(line, h) {
				t.Errorf("root module graph has %s", line)
			}
		}
	}
}
