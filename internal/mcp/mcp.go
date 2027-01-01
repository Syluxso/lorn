// Package mcp is Lorn's MCP server, over HTTP or stdio. It exposes one tool, lorn_invocation.
// The lorn facade exposes it as Runtime.MCPHandler and Runtime.ServeMCP.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/Syluxso/lorn/internal/httpapi"
)

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type call struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// Handler is the HTTP MCP endpoint.
func Handler(svc httpapi.Service, version string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, httpapi.MaxBytes(svc.HTTP()))
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			httpapi.WriteErr(w, http.StatusBadRequest, err)
			return
		}
		status, body := handle(r.Context(), svc, version, req, r.Header.Get("Authorization"))
		httpapi.WriteJSON(w, status, body)
	})
}

// ServeStdio speaks MCP on in and out, one JSON object per message.
// Stdio has no header, so Auth sees an empty authorization.
func ServeStdio(ctx context.Context, svc httpapi.Service, version string, in io.Reader, out io.Writer) error {
	dec := json.NewDecoder(in)
	enc := json.NewEncoder(out)
	for {
		var req request
		if err := dec.Decode(&req); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		_, body := handle(ctx, svc, version, req, "")
		if err := enc.Encode(body); err != nil {
			return err
		}
	}
}

var inputSchema = map[string]any{
	"type": "object",
	"properties": map[string]any{
		"invocation":       map[string]string{"type": "string"},
		"input":            map[string]string{"type": "string"},
		"model":            map[string]string{"type": "string"},
		"mode":             map[string]string{"type": "string"},
		"parentId":         map[string]string{"type": "string"},
		"parentType":       map[string]string{"type": "string"},
		"inheritContext":   map[string]string{"type": "boolean"},
		"wait":             map[string]string{"type": "boolean"},
		"await":            map[string]string{"type": "boolean"},
		"compression":      map[string]string{"type": "string"},
		"compressionLimit": map[string]string{"type": "number"},
		"context":          map[string]string{"type": "boolean"},
		"conversationId":   map[string]string{"type": "string"},
		"entityId":         map[string]string{"type": "string"},
		"maxLoops":         map[string]string{"type": "number"},
		"owner":            map[string]string{"type": "object"},
		"toolPolicy":       map[string]string{"type": "string"},
		"usage":            map[string]string{"type": "string"},
	},
	"required": []string{"input"},
}

func handle(ctx context.Context, svc httpapi.Service, version string, req request, authorization string) (int, any) {
	if svc.AuthOn() && req.Method != "" {
		if _, err := svc.Identify(ctx, authorization); err != nil {
			return httpapi.AuthStatus(err), map[string]string{"error": err.Error()}
		}
	}
	switch req.Method {
	case "initialize":
		return http.StatusOK, result(req.ID, map[string]any{
			"protocolVersion": "2024-11-05",
			"serverInfo":      map[string]string{"name": "lorn", "version": version},
			"capabilities":    map[string]any{"tools": map[string]any{}},
		})
	case "tools/list":
		return http.StatusOK, result(req.ID, map[string]any{
			"tools": []map[string]any{{
				"name":        "lorn_invocation",
				"description": "Enqueue one Lorn invocation.",
				"inputSchema": inputSchema,
			}},
		})
	case "tools/call":
		var c call
		if err := json.Unmarshal(req.Params, &c); err != nil {
			return http.StatusBadRequest, map[string]string{"error": err.Error()}
		}
		var args httpapi.Body
		_ = json.Unmarshal(c.Arguments, &args)
		id, err := svc.Identify(ctx, authorization)
		if err != nil {
			return httpapi.AuthStatus(err), map[string]string{"error": err.Error()}
		}
		scope := svc.CallerScope(id)
		invID, err := svc.Enqueue(ctx, args.Request(id))
		if err != nil {
			return http.StatusBadRequest, map[string]string{"error": err.Error()}
		}
		if args.Await != nil && !*args.Await {
			return http.StatusOK, text(req.ID, map[string]any{"id": invID})
		}
		if err := svc.Await(ctx, scope, invID); err != nil {
			return http.StatusBadGateway, map[string]string{"error": err.Error()}
		}
		inv, err := svc.Get(ctx, scope, invID)
		if err != nil {
			return http.StatusInternalServerError, map[string]string{"error": err.Error()}
		}
		return http.StatusOK, text(req.ID, map[string]any{"invocation": inv})
	default:
		return http.StatusOK, map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"error":   map[string]any{"code": -32601, "message": "method not found"},
		}
	}
}

func text(id any, v any) map[string]any {
	raw, _ := json.Marshal(v)
	return result(id, map[string]any{
		"content": []map[string]string{{"type": "text", "text": string(raw)}},
	})
}

func result(id any, res any) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "result": res}
}
