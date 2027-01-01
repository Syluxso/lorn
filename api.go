package lorn

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

type turnBody struct {
	Turn            string            `json:"turn"`
	Input           string            `json:"input"`
	Model           string            `json:"model"`
	Envelope        string            `json:"envelope"`
	Context         *bool             `json:"context"`
	MaxLoops        int               `json:"maxLoops"`
	ToolMode        string            `json:"toolMode"`
	Compaction      string            `json:"compaction"`
	CompactionLimit int               `json:"compactionLimit"`
	Usage           string            `json:"usage"`
	EntityID        string            `json:"entityId"`
	Owner           map[string]string `json:"owner"`
}

// Handler is the HTTP API. It uses the same Runtime as the CLI and MCP server.
// A nil Auth accepts every request and stores an empty identity.
func Handler(rt *Runtime) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/turns", func(w http.ResponseWriter, r *http.Request) {
		var body turnBody
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		id, err := rt.identify(r)
		if err != nil {
			writeErr(w, http.StatusUnauthorized, err)
			return
		}
		turnID, err := rt.Submit(r.Context(), SubmitRequest{
			Turn: body.Turn, Input: body.Input, Model: body.Model, Envelope: body.Envelope, Context: body.Context, MaxLoops: body.MaxLoops, ToolMode: body.ToolMode, Compaction: body.Compaction, CompactionLimit: body.CompactionLimit, Usage: body.Usage, EntityID: body.EntityID, Owner: body.Owner, Identity: id,
		})
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err := rt.Drain(r.Context()); err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		turn, err := rt.Get(r.Context(), turnID)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"turn": turn})
	})
	mux.HandleFunc("GET /v1/turns/{id}/trace", func(w http.ResponseWriter, r *http.Request) {
		if _, err := rt.identify(r); err != nil {
			writeErr(w, http.StatusUnauthorized, err)
			return
		}
		trace, err := rt.Trace(r.Context(), r.PathValue("id"))
		if err != nil {
			writeErr(w, http.StatusNotFound, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"trace": trace})
	})
	mux.HandleFunc("GET /v1/turns/{id}", func(w http.ResponseWriter, r *http.Request) {
		if _, err := rt.identify(r); err != nil {
			writeErr(w, http.StatusUnauthorized, err)
			return
		}
		turn, err := rt.Get(r.Context(), r.PathValue("id"))
		if err != nil {
			writeErr(w, http.StatusNotFound, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"turn": turn})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	return mux
}

func (rt *Runtime) identify(r *http.Request) (Identity, error) {
	return rt.identifyHeader(r.Context(), r.Header.Get("Authorization"))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

// Serve starts the API on addr, for example ":8080".
func Serve(rt *Runtime, addr string) error {
	if strings.TrimSpace(addr) == "" {
		addr = ":8080"
	}
	return http.ListenAndServe(addr, Handler(rt))
}
