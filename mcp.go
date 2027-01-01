package lorn

import (
	"encoding/json"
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

// MCPHandler is a small MCP endpoint. It exposes one tool, lorn_run.
// The tool calls the same Runtime as the API and the CLI.
func MCPHandler(rt *Runtime) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req mcpRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		switch req.Method {
		case "initialize":
			writeJSON(w, http.StatusOK, mcpResult(req.ID, map[string]any{
				"protocolVersion": "2024-11-05",
				"serverInfo":      map[string]string{"name": "lorn", "version": "0.1.0"},
				"capabilities":    map[string]any{"tools": map[string]any{}},
			}))
		case "tools/list":
			writeJSON(w, http.StatusOK, mcpResult(req.ID, map[string]any{
				"tools": []map[string]any{{
					"name":        "lorn_run",
					"description": "Run one Lorn agent turn sequence.",
					"inputSchema": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"run":   map[string]string{"type": "string"},
							"input": map[string]string{"type": "string"},
							"model": map[string]string{"type": "string"},
						},
						"required": []string{"input"},
					},
				}},
			}))
		case "tools/call":
			var call mcpCall
			if err := json.Unmarshal(req.Params, &call); err != nil {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
			var args runBody
			_ = json.Unmarshal(call.Arguments, &args)
			id, err := rt.identify(r)
			if err != nil {
				writeErr(w, http.StatusUnauthorized, err)
				return
			}
			runID, err := rt.Submit(r.Context(), SubmitRequest{
				Kind: args.Run, Input: args.Input, Model: args.Model, Identity: id,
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
			raw, _ := json.Marshal(map[string]any{"run": rec, "turns": turns})
			writeJSON(w, http.StatusOK, mcpResult(req.ID, map[string]any{
				"content": []map[string]string{{"type": "text", "text": string(raw)}},
			}))
		default:
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"error":   map[string]any{"code": -32601, "message": "method not found"},
			})
		}
	})
}

func mcpResult(id any, result any) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "result": result}
}
