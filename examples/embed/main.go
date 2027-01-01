// Command embed shows Lorn inside a host program.
//
// It imports only the facade and the SQLite driver, mounts the HTTP API under /agent/,
// and runs a worker in the background. Nothing from Kafka or Postgres is compiled in.
package main

import (
	"context"
	"log"
	"net/http"
	"os/signal"
	"syscall"

	"github.com/Syluxso/lorn"
	_ "github.com/Syluxso/lorn/sqlite"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg := lorn.DefaultConfig()
	cfg.Runtime.Driver = "poll"
	rt, err := lorn.Open(ctx, cfg, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer rt.Close()

	// The host decides who is calling. Here one development token acts as one user.
	rt.Auth = lorn.TokenAuth{Token: "dev", Identity: lorn.Identity{
		Principal: lorn.Principal{OrganizationID: "org-1", UserID: "user-1"},
	}}

	go func() {
		if err := rt.Work(ctx); err != nil && ctx.Err() == nil {
			log.Print(err)
		}
	}()

	mux := http.NewServeMux()
	mux.Handle("/agent/", http.StripPrefix("/agent", rt.HTTPHandler()))
	mux.Handle("/agent/mcp", http.StripPrefix("/agent", rt.MCPHandler()))
	srv := rt.HTTPServer(":8080", mux)
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	log.Printf("host listening on %s", srv.Addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
