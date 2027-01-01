package lorn

import (
	"context"
	"io"
	"net/http"

	"github.com/Syluxso/lorn/internal/httpapi"
	"github.com/Syluxso/lorn/internal/mcp"
)

// HTTPHandler is the HTTP API on this runtime: POST /v1/invocations,
// GET /v1/invocations/{id}, GET /v1/invocations/{id}/trace, POST /v1/invocations/{id}/cancel,
// GET /v1/conversations, GET, PATCH and DELETE /v1/conversations/{id}, and GET /healthz.
// Mount it on your own server, under a prefix with http.StripPrefix if you like.
// Requests are identified by rt.Auth. A nil Auth accepts every request with an empty identity.
func (rt *Runtime) HTTPHandler() http.Handler { return httpapi.Handler(service{rt}) }

// MCPHandler is the MCP endpoint over HTTP, with the tools lorn_invocation, lorn_cancel,
// lorn_conversations, lorn_conversation_rename and lorn_conversation_delete.
func (rt *Runtime) MCPHandler() http.Handler { return mcp.Handler(service{rt}, Version) }

// ServeMCP speaks MCP on in and out, one JSON object per message, until in ends.
func (rt *Runtime) ServeMCP(ctx context.Context, in io.Reader, out io.Writer) error {
	return mcp.ServeStdio(ctx, service{rt}, Version, in, out)
}

// HTTPServer returns a server for handler with the header, read, write, and idle timeouts from config.
// A nil handler serves HTTPHandler.
func (rt *Runtime) HTTPServer(addr string, handler http.Handler) *http.Server {
	if handler == nil {
		handler = rt.HTTPHandler()
	}
	return httpapi.Server(addr, handler, rt.httpConfig())
}

func (rt *Runtime) httpConfig() HTTPConfig {
	if rt.cfg == nil {
		return HTTPConfig{}
	}
	return rt.cfg.HTTP
}

// Handler is the HTTP API.
//
// Deprecated: use rt.HTTPHandler.
func Handler(rt *Runtime) http.Handler { return rt.HTTPHandler() }

// MCPHandler is the HTTP MCP endpoint.
//
// Deprecated: use rt.MCPHandler.
func MCPHandler(rt *Runtime) http.Handler { return rt.MCPHandler() }

// ServeStdio speaks MCP on stdin and stdout.
//
// Deprecated: use rt.ServeMCP.
func ServeStdio(ctx context.Context, rt *Runtime, in io.Reader, out io.Writer) error {
	return rt.ServeMCP(ctx, in, out)
}

// Serve starts the HTTP API on addr, for example ":8080".
//
// Deprecated: use rt.HTTPServer(addr, nil).ListenAndServe().
func Serve(rt *Runtime, addr string) error { return rt.HTTPServer(addr, nil).ListenAndServe() }

// service adapts the runtime to what the HTTP and MCP surfaces need,
// without adding those methods to the public Runtime.
type service struct{ rt *Runtime }

func (s service) Enqueue(ctx context.Context, req EnqueueRequest) (string, error) {
	return s.rt.Enqueue(ctx, req)
}

func (s service) Await(ctx context.Context, scope Scope, id string) error {
	return s.rt.Await(ctx, scope, id)
}

func (s service) Get(ctx context.Context, scope Scope, id string) (Invocation, error) {
	return s.rt.Get(ctx, scope, id)
}

func (s service) Trace(ctx context.Context, scope Scope, id string) (Trace, error) {
	return s.rt.Trace(ctx, scope, id)
}

func (s service) Cancel(ctx context.Context, scope Scope, id string) error {
	return s.rt.Cancel(ctx, scope, id)
}

func (s service) Conversations(ctx context.Context, scope Scope) ([]Conversation, error) {
	return s.rt.Conversations(ctx, scope)
}

func (s service) Conversation(ctx context.Context, scope Scope, id string) (Conversation, error) {
	return s.rt.Conversation(ctx, scope, id)
}

func (s service) RenameConversation(ctx context.Context, scope Scope, id, title string) error {
	return s.rt.RenameConversation(ctx, scope, id, title)
}

func (s service) DeleteConversation(ctx context.Context, scope Scope, id string) error {
	return s.rt.DeleteConversation(ctx, scope, id)
}

func (s service) Identify(ctx context.Context, authorization string) (Identity, error) {
	if s.rt.Auth == nil {
		return Identity{}, nil
	}
	return s.rt.Auth.Identify(ctx, authorization)
}

func (s service) AuthOn() bool { return s.rt.Auth != nil }

func (s service) CallerScope(id Identity) Scope { return s.rt.callerScope(id) }

func (s service) HTTP() HTTPConfig { return s.rt.httpConfig() }
