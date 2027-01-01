package lorn

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

type turnBody struct {
	Invocation       string            `json:"invocation"`
	Input            string            `json:"input"`
	Model            string            `json:"model"`
	Mode             string            `json:"mode"`
	Context          *bool             `json:"context"`
	MaxLoops         int               `json:"maxLoops"`
	ToolPolicy       string            `json:"toolPolicy"`
	Compression      string            `json:"compression"`
	CompressionLimit int               `json:"compressionLimit"`
	Usage            string            `json:"usage"`
	EntityID         string            `json:"entityId"`
	Owner            map[string]string `json:"owner"`
	ParentID         string            `json:"parentId"`
	ParentType       string            `json:"parentType"`
	InheritContext   *bool             `json:"inheritContext"`
	Wait             *bool             `json:"wait"`
	Await            *bool             `json:"await"`
	ConversationID   string            `json:"conversationId"`
}

// Handler is the HTTP API. It uses the same Runtime as the CLI and MCP server.
// A nil Auth accepts every request and stores an empty identity.
func Handler(rt *Runtime) http.Handler {
	mux := http.NewServeMux()
	// body limit is applied below
	mux.HandleFunc("POST /v1/invocations", func(w http.ResponseWriter, r *http.Request) {
		var body turnBody
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			if tooLarge(err) {
				writeErr(w, http.StatusRequestEntityTooLarge, err)
				return
			}
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		id, err := rt.identify(r)
		if err != nil {
			writeAuthErr(w, err)
			return
		}
		scope := rt.callerScope(id)
		turnID, err := rt.Enqueue(r.Context(), EnqueueRequest{
			Invocation: body.Invocation, Input: body.Input, Model: body.Model, Mode: body.Mode, Context: body.Context, MaxLoops: body.MaxLoops, ToolPolicy: body.ToolPolicy, Compression: body.Compression, CompressionLimit: body.CompressionLimit, Usage: body.Usage, EntityID: body.EntityID, Owner: body.Owner, ParentID: body.ParentID, ParentType: body.ParentType, InheritContext: body.InheritContext, Wait: body.Wait, ConversationID: body.ConversationID, Identity: id,
		})
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if body.Await != nil && !*body.Await {
			writeJSON(w, http.StatusAccepted, map[string]any{"id": turnID})
			return
		}
		if err := rt.Await(r.Context(), scope, turnID); err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		turn, err := rt.Get(r.Context(), scope, turnID)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"invocation": turn})
	})
	mux.HandleFunc("GET /v1/invocations/{id}/trace", func(w http.ResponseWriter, r *http.Request) {
		id, err := rt.identify(r)
		if err != nil {
			writeAuthErr(w, err)
			return
		}
		trace, err := rt.Trace(r.Context(), rt.callerScope(id), r.PathValue("id"))
		if err != nil {
			writeErr(w, http.StatusNotFound, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"trace": trace})
	})
	mux.HandleFunc("GET /v1/invocations/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := rt.identify(r)
		if err != nil {
			writeAuthErr(w, err)
			return
		}
		turn, err := rt.Get(r.Context(), rt.callerScope(id), r.PathValue("id"))
		if err != nil {
			writeErr(w, http.StatusNotFound, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"invocation": turn})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, rt.maxBytes())
		mux.ServeHTTP(w, r)
	})
}

func tooLarge(err error) bool {
	var maxErr *http.MaxBytesError
	return errors.As(err, &maxErr) || strings.Contains(err.Error(), "request body too large")
}

func (rt *Runtime) maxBytes() int64 {
	if rt.cfg != nil && rt.cfg.HTTP.MaxBytes > 0 {
		return rt.cfg.HTTP.MaxBytes
	}
	return 1 << 20
}

func (rt *Runtime) httpTimeouts() (header, read, write, idle time.Duration) {
	parse := func(raw, fallback string) time.Duration {
		if strings.TrimSpace(raw) == "" {
			raw = fallback
		}
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			d, _ = time.ParseDuration(fallback)
		}
		return d
	}
	cfg := HTTPConfig{}
	if rt.cfg != nil {
		cfg = rt.cfg.HTTP
	}
	return parse(cfg.HeaderTimeout, "5s"), parse(cfg.ReadTimeout, "15s"), parse(cfg.WriteTimeout, "60s"), parse(cfg.IdleTimeout, "60s")
}

// HTTPServer returns the API server with header, read, write, and idle timeouts.
func (rt *Runtime) HTTPServer(addr string, handler http.Handler) *http.Server {
	if strings.TrimSpace(addr) == "" {
		addr = ":8080"
	}
	if handler == nil {
		handler = Handler(rt)
	}
	header, read, write, idle := rt.httpTimeouts()
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: header,
		ReadTimeout:       read,
		WriteTimeout:      write,
		IdleTimeout:       idle,
	}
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

func writeAuthErr(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	if errors.Is(err, ErrUnauthenticated) {
		status = http.StatusUnauthorized
	}
	if errors.Is(err, ErrForbidden) {
		status = http.StatusForbidden
	}
	writeErr(w, status, err)
}

// Serve starts the API on addr, for example ":8080".
func Serve(rt *Runtime, addr string) error {
	if strings.TrimSpace(addr) == "" {
		addr = ":8080"
	}
	return rt.HTTPServer(addr, Handler(rt)).ListenAndServe()
}
