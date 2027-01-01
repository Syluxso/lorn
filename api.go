package lorn

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

type runBody struct {
	Run   string `json:"run"`
	Input string `json:"input"`
	Model string `json:"model"`
}

// Handler is the HTTP API. It uses the same Runtime as the CLI and MCP server.
// A nil Auth accepts every request and stores an empty identity.
func Handler(rt *Runtime) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/runs", func(w http.ResponseWriter, r *http.Request) {
		var body runBody
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		id, err := rt.identify(r)
		if err != nil {
			writeErr(w, http.StatusUnauthorized, err)
			return
		}
		runID, err := rt.Submit(r.Context(), SubmitRequest{
			Kind: body.Run, Input: body.Input, Model: body.Model, Identity: id,
		})
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err := rt.Drain(r.Context()); err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		rec, turns, err := rt.Get(r.Context(), runID)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"run": rec, "turns": turns})
	})
	mux.HandleFunc("GET /v1/runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		if _, err := rt.identify(r); err != nil {
			writeErr(w, http.StatusUnauthorized, err)
			return
		}
		rec, turns, err := rt.Get(r.Context(), r.PathValue("id"))
		if err != nil {
			writeErr(w, http.StatusNotFound, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"run": rec, "turns": turns})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	return mux
}

func (rt *Runtime) identify(r *http.Request) (Identity, error) {
	if rt.Auth == nil {
		return Identity{}, nil
	}
	return rt.Auth.Identify(r.Context(), r.Header.Get("Authorization"))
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
