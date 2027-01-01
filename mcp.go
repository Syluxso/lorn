package lorn

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

type mcpRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type mcpCall struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// MCPHandler is the HTTP MCP endpoint. It exposes one tool, lorn_invocation.
func MCPHandler(rt *Runtime) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req mcpRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		status, body := rt.mcpHTTP(r.Context(), req, r.Header.Get("Authorization"))
		writeJSON(w, status, body)
	})
}

// ServeStdio speaks MCP on stdin and stdout, one JSON object per message.
func ServeStdio(ctx context.Context, rt *Runtime, in io.Reader, out io.Writer) error {
	dec := json.NewDecoder(in)
	enc := json.NewEncoder(out)
	for {
		var req mcpRequest
		if err := dec.Decode(&req); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		_, body := rt.mcpHTTP(ctx, req, "")
		if err := enc.Encode(body); err != nil {
			return err
		}
	}
}

func (rt *Runtime) mcpHTTP(ctx context.Context, req mcpRequest, authorization string) (int, any) {
	if rt.Auth != nil && req.Method != "" {
		if _, err := rt.identifyHeader(ctx, authorization); err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, ErrUnauthenticated) {
				status = http.StatusUnauthorized
			}
			if errors.Is(err, ErrForbidden) {
				status = http.StatusForbidden
			}
			return status, map[string]string{"error": err.Error()}
		}
	}
	switch req.Method {
	case "initialize":
		return http.StatusOK, mcpResult(req.ID, map[string]any{
			"protocolVersion": "2024-11-05",
			"serverInfo":      map[string]string{"name": "lorn", "version": Version},
			"capabilities":    map[string]any{"tools": map[string]any{}},
		})
	case "tools/list":
		return http.StatusOK, mcpResult(req.ID, map[string]any{
			"tools": []map[string]any{{
				"name":        "lorn_invocation",
				"description": "Enqueue one Lorn invocation.",
				"inputSchema": map[string]any{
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
						"compression":      map[string]string{"type": "string"},
						"compressionLimit": map[string]string{"type": "number"},
						"context":          map[string]string{"type": "boolean"},
						"entityId":         map[string]string{"type": "string"},
						"maxLoops":         map[string]string{"type": "number"},
						"owner":            map[string]string{"type": "object"},
						"toolPolicy":       map[string]string{"type": "string"},
						"usage":            map[string]string{"type": "string"},
					},
					"required": []string{"input"},
				},
			}},
		})
	case "tools/call":
		var call mcpCall
		if err := json.Unmarshal(req.Params, &call); err != nil {
			return http.StatusBadRequest, map[string]string{"error": err.Error()}
		}
		var args turnBody
		_ = json.Unmarshal(call.Arguments, &args)
		id, err := rt.identifyHeader(ctx, authorization)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, ErrUnauthenticated) {
				status = http.StatusUnauthorized
			}
			if errors.Is(err, ErrForbidden) {
				status = http.StatusForbidden
			}
			return status, map[string]string{"error": err.Error()}
		}
		scope := rt.callerScope(id)
		turnID, err := rt.Enqueue(ctx, EnqueueRequest{
			Invocation: args.Invocation, Input: args.Input, Model: args.Model, Mode: args.Mode, Context: args.Context, MaxLoops: args.MaxLoops, ToolPolicy: args.ToolPolicy, Compression: args.Compression, CompressionLimit: args.CompressionLimit, Usage: args.Usage, EntityID: args.EntityID, Owner: args.Owner, ParentID: args.ParentID, ParentType: args.ParentType, InheritContext: args.InheritContext, Wait: args.Wait, ConversationID: args.ConversationID, Identity: id,
		})
		if err != nil {
			return http.StatusBadRequest, map[string]string{"error": err.Error()}
		}
		if args.Await != nil && !*args.Await {
			raw, _ := json.Marshal(map[string]any{"id": turnID})
			return http.StatusOK, mcpResult(req.ID, map[string]any{
				"content": []map[string]string{{"type": "text", "text": string(raw)}},
			})
		}
		if err := rt.Await(ctx, scope, turnID); err != nil {
			return http.StatusBadGateway, map[string]string{"error": err.Error()}
		}
		turn, err := rt.Get(ctx, scope, turnID)
		if err != nil {
			return http.StatusInternalServerError, map[string]string{"error": err.Error()}
		}
		raw, _ := json.Marshal(map[string]any{"invocation": turn})
		return http.StatusOK, mcpResult(req.ID, map[string]any{
			"content": []map[string]string{{"type": "text", "text": string(raw)}},
		})
	default:
		return http.StatusOK, map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"error":   map[string]any{"code": -32601, "message": "method not found"},
		}
	}
}

func (rt *Runtime) identifyHeader(ctx context.Context, authorization string) (Identity, error) {
	if rt.Auth == nil {
		return Identity{}, nil
	}
	return rt.Auth.Identify(ctx, authorization)
}

func mcpResult(id any, result any) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "result": result}
}
