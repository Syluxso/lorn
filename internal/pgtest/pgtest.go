// Package pgtest gives each test its own Postgres schema.
// Tests import it; no library code does. The test must also link the postgres
// driver (import github.com/Syluxso/lorn/postgres), which registers database/sql "pgx".
package pgtest

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// DSN returns LORN_POSTGRES_DSN pointed at a new, empty schema that is dropped
// when the test ends. It skips the test when LORN_POSTGRES_DSN is not set.
func DSN(t testing.TB) string {
	t.Helper()
	base := strings.TrimSpace(os.Getenv("LORN_POSTGRES_DSN"))
	if base == "" {
		t.Skip("set LORN_POSTGRES_DSN to run the postgres tests")
	}
	u, err := url.Parse(base)
	if err != nil {
		t.Fatalf("LORN_POSTGRES_DSN: %v", err)
	}
	schema := "lorn_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	db, err := sql.Open("pgx", base)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE SCHEMA `+schema); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DROP SCHEMA `+schema+` CASCADE`)
		_ = db.Close()
	})
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}
