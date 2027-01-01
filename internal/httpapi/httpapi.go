// Package httpapi is Lorn's HTTP API. The lorn facade exposes it as Runtime.HTTPHandler.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Syluxso/lorn/core"
)

// Service is what the HTTP API and the MCP server need from the runtime.
type Service interface {
	Enqueue(ctx context.Context, req core.EnqueueRequest) (string, error)
	Await(ctx context.Context, scope core.Scope, id string) error
	Get(ctx context.Context, scope core.Scope, id string) (core.Invocation, error)
	Trace(ctx context.Context, scope core.Scope, id string) (core.Trace, error)
	Cancel(ctx context.Context, scope core.Scope, id string) error
	Conversations(ctx context.Context, scope core.Scope) ([]core.Conversation, error)
	Conversation(ctx context.Context, scope core.Scope, id string) (core.Conversation, error)
	RenameConversation(ctx context.Context, scope core.Scope, id, title string) error
	DeleteConversation(ctx context.Context, scope core.Scope, id string) error
	// Identify asks the host's Auth. With no Auth it returns an empty identity.
	Identify(ctx context.Context, authorization string) (core.Identity, error)
	// AuthOn reports that the host set an Auth.
	AuthOn() bool
	// CallerScope is the read scope for an identity.
	CallerScope(id core.Identity) core.Scope
	HTTP() core.HTTPConfig
}

// Body is the invocation request for HTTP and MCP.
// It has no identity fields: identity comes only from the host's Auth.
type Body struct {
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

// Request turns the body into an enqueue request for id.
func (b Body) Request(id core.Identity) core.EnqueueRequest {
	return core.EnqueueRequest{
		Invocation: b.Invocation, Input: b.Input, Model: b.Model, Mode: b.Mode, Context: b.Context,
		MaxLoops: b.MaxLoops, ToolPolicy: b.ToolPolicy, Compression: b.Compression,
		CompressionLimit: b.CompressionLimit, Usage: b.Usage, EntityID: b.EntityID, Owner: b.Owner,
		ParentID: b.ParentID, ParentType: b.ParentType, InheritContext: b.InheritContext, Wait: b.Wait,
		ConversationID: b.ConversationID, Identity: id,
	}
}

// Handler is the HTTP API. Routes are relative, so a host can mount it under a prefix with http.StripPrefix.
func Handler(svc Service) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/invocations", func(w http.ResponseWriter, r *http.Request) {
		var body Body
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			if tooLarge(err) {
				WriteErr(w, http.StatusRequestEntityTooLarge, err)
				return
			}
			WriteErr(w, http.StatusBadRequest, err)
			return
		}
		id, err := svc.Identify(r.Context(), r.Header.Get("Authorization"))
		if err != nil {
			WriteErr(w, AuthStatus(err), err)
			return
		}
		scope := svc.CallerScope(id)
		invID, err := svc.Enqueue(r.Context(), body.Request(id))
		if err != nil {
			WriteErr(w, http.StatusBadRequest, err)
			return
		}
		if body.Await != nil && !*body.Await {
			WriteJSON(w, http.StatusAccepted, map[string]any{"id": invID})
			return
		}
		if err := svc.Await(r.Context(), scope, invID); err != nil {
			status := http.StatusBadGateway
			if errors.Is(err, core.ErrCancelled) {
				status = http.StatusConflict
			}
			WriteErr(w, status, err)
			return
		}
		inv, err := svc.Get(r.Context(), scope, invID)
		if err != nil {
			WriteErr(w, http.StatusInternalServerError, err)
			return
		}
		WriteJSON(w, http.StatusOK, map[string]any{"invocation": inv})
	})
	mux.HandleFunc("GET /v1/invocations/{id}/trace", func(w http.ResponseWriter, r *http.Request) {
		id, err := svc.Identify(r.Context(), r.Header.Get("Authorization"))
		if err != nil {
			WriteErr(w, AuthStatus(err), err)
			return
		}
		trace, err := svc.Trace(r.Context(), svc.CallerScope(id), r.PathValue("id"))
		if err != nil {
			WriteErr(w, http.StatusNotFound, err)
			return
		}
		WriteJSON(w, http.StatusOK, map[string]any{"trace": trace})
	})
	mux.HandleFunc("GET /v1/invocations/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := svc.Identify(r.Context(), r.Header.Get("Authorization"))
		if err != nil {
			WriteErr(w, AuthStatus(err), err)
			return
		}
		inv, err := svc.Get(r.Context(), svc.CallerScope(id), r.PathValue("id"))
		if err != nil {
			WriteErr(w, http.StatusNotFound, err)
			return
		}
		WriteJSON(w, http.StatusOK, map[string]any{"invocation": inv})
	})
	mux.HandleFunc("POST /v1/invocations/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		scope, ok := callerScope(w, r, svc)
		if !ok {
			return
		}
		if err := svc.Cancel(r.Context(), scope, r.PathValue("id")); err != nil {
			WriteErr(w, ErrStatus(err), err)
			return
		}
		WriteJSON(w, http.StatusOK, map[string]string{"id": r.PathValue("id"), "status": "cancelled"})
	})
	mux.HandleFunc("GET /v1/conversations", func(w http.ResponseWriter, r *http.Request) {
		scope, ok := callerScope(w, r, svc)
		if !ok {
			return
		}
		list, err := svc.Conversations(r.Context(), scope)
		if err != nil {
			WriteErr(w, ErrStatus(err), err)
			return
		}
		if list == nil {
			list = []core.Conversation{}
		}
		WriteJSON(w, http.StatusOK, map[string]any{"conversations": list})
	})
	mux.HandleFunc("GET /v1/conversations/{id}", func(w http.ResponseWriter, r *http.Request) {
		scope, ok := callerScope(w, r, svc)
		if !ok {
			return
		}
		c, err := svc.Conversation(r.Context(), scope, r.PathValue("id"))
		if err != nil {
			WriteErr(w, ErrStatus(err), err)
			return
		}
		WriteJSON(w, http.StatusOK, map[string]any{"conversation": c})
	})
	mux.HandleFunc("PATCH /v1/conversations/{id}", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Title string `json:"title"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			WriteErr(w, http.StatusBadRequest, err)
			return
		}
		scope, ok := callerScope(w, r, svc)
		if !ok {
			return
		}
		if err := svc.RenameConversation(r.Context(), scope, r.PathValue("id"), body.Title); err != nil {
			WriteErr(w, ErrStatus(err), err)
			return
		}
		c, err := svc.Conversation(r.Context(), scope, r.PathValue("id"))
		if err != nil {
			WriteErr(w, ErrStatus(err), err)
			return
		}
		WriteJSON(w, http.StatusOK, map[string]any{"conversation": c})
	})
	mux.HandleFunc("DELETE /v1/conversations/{id}", func(w http.ResponseWriter, r *http.Request) {
		scope, ok := callerScope(w, r, svc)
		if !ok {
			return
		}
		if err := svc.DeleteConversation(r.Context(), scope, r.PathValue("id")); err != nil {
			WriteErr(w, ErrStatus(err), err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, MaxBytes(svc.HTTP()))
		mux.ServeHTTP(w, r)
	})
}

// Server returns an http.Server with header, read, write, and idle timeouts from cfg.
func Server(addr string, handler http.Handler, cfg core.HTTPConfig) *http.Server {
	if strings.TrimSpace(addr) == "" {
		addr = ":8080"
	}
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
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: parse(cfg.HeaderTimeout, "5s"),
		ReadTimeout:       parse(cfg.ReadTimeout, "15s"),
		WriteTimeout:      parse(cfg.WriteTimeout, "60s"),
		IdleTimeout:       parse(cfg.IdleTimeout, "60s"),
	}
}

// MaxBytes is the request body cap. Zero is 1 MiB.
func MaxBytes(cfg core.HTTPConfig) int64 {
	if cfg.MaxBytes > 0 {
		return cfg.MaxBytes
	}
	return 1 << 20
}

func tooLarge(err error) bool {
	var maxErr *http.MaxBytesError
	return errors.As(err, &maxErr) || strings.Contains(err.Error(), "request body too large")
}

func callerScope(w http.ResponseWriter, r *http.Request, svc Service) (core.Scope, bool) {
	id, err := svc.Identify(r.Context(), r.Header.Get("Authorization"))
	if err != nil {
		WriteErr(w, AuthStatus(err), err)
		return core.Scope{}, false
	}
	return svc.CallerScope(id), true
}

// ErrStatus maps a runtime error to 404, 409, 401, 403, or 500.
func ErrStatus(err error) int {
	switch {
	case errors.Is(err, core.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, core.ErrFinished), errors.Is(err, core.ErrCancelled):
		return http.StatusConflict
	case errors.Is(err, core.ErrUnauthenticated), errors.Is(err, core.ErrForbidden):
		return AuthStatus(err)
	default:
		return http.StatusInternalServerError
	}
}

// AuthStatus maps an Auth error to 401, 403, or 500.
func AuthStatus(err error) int {
	switch {
	case errors.Is(err, core.ErrUnauthenticated):
		return http.StatusUnauthorized
	case errors.Is(err, core.ErrForbidden):
		return http.StatusForbidden
	default:
		return http.StatusInternalServerError
	}
}

// WriteJSON writes v with status.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// WriteErr writes {"error": ...} with status.
func WriteErr(w http.ResponseWriter, status int, err error) {
	WriteJSON(w, status, map[string]string{"error": err.Error()})
}
