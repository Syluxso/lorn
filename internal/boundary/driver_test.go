package boundary

import (
	"context"
	"strings"
	"testing"

	"github.com/Syluxso/lorn"
)

// This package imports no driver, so the default SQLite config must say what to import.
func TestOpenWithoutDriverNamesTheImport(t *testing.T) {
	cfg := lorn.DefaultConfig()
	cfg.Async.DSN = t.TempDir() + "/async.db"
	cfg.Memory.DSN = t.TempDir() + "/memory.db"
	_, err := lorn.Open(context.Background(), cfg, nil)
	if err == nil {
		t.Fatal("open succeeded with no driver imported")
	}
	if !strings.Contains(err.Error(), `import _ "github.com/Syluxso/lorn/sqlite"`) {
		t.Fatalf("error %q does not name the import", err)
	}
	cfg.Async.Driver = "made-up"
	_, err = lorn.Open(context.Background(), cfg, nil)
	if err == nil || !strings.Contains(err.Error(), `unknown async driver "made-up"`) {
		t.Fatalf("error %v", err)
	}
}
