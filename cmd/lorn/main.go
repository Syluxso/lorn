package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"

	"github.com/Syluxso/lorn"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "turn":
		turn(os.Args[2:])
	case "serve":
		serve(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `lorn is the headless Go agent runtime.

  lorn turn -input "hello"
  lorn serve -addr :8080

`)
}

func open(configPath string) *lorn.Runtime {
	cfg, err := lorn.LoadConfig(configPath)
	if err != nil {
		log.Fatal(err)
	}
	rt, err := lorn.Open(context.Background(), cfg, nil)
	if err != nil {
		log.Fatal(err)
	}
	return rt
}

func turn(args []string) {
	fs := flag.NewFlagSet("turn", flag.ExitOnError)
	configPath := fs.String("config", "", "path to lorn.yaml")
	input := fs.String("input", "", "user input")
	name := fs.String("turn", "agent", "turn name from config")
	model := fs.String("model", "", "optional model override for this turn")
	trace := fs.Bool("trace", false, "print the internal run id")
	_ = fs.Parse(args)

	rt := open(*configPath)
	ctx := context.Background()
	id, err := rt.Submit(ctx, lorn.SubmitRequest{Turn: *name, Input: *input, Model: *model})
	if err != nil {
		log.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		log.Fatal(err)
	}
	got, err := rt.Get(ctx, id)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s %s\n", got.ID, got.Status)
	for _, step := range got.Steps {
		fmt.Printf("%d %s %s\n", step.Seq, step.Model, step.Content)
	}
	if *trace {
		tr, err := rt.Trace(ctx, id)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("run %s\n", tr.RunID)
	}
}

func serve(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	configPath := fs.String("config", "", "path to lorn.yaml")
	addr := fs.String("addr", ":8080", "listen address")
	_ = fs.Parse(args)

	rt := open(*configPath)
	mux := http.NewServeMux()
	mux.Handle("/mcp", lorn.MCPHandler(rt))
	mux.Handle("/", lorn.Handler(rt))
	log.Printf("lorn listening on %s", *addr)
	log.Fatal(http.ListenAndServe(*addr, mux))
}
