package lorn

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A host mounts Lorn's routes under its own prefix on its own mux.
func TestHTTPHandlerMountsUnderAHostPrefix(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	rt.Auth = TokenAuth{Token: "t", Identity: Identity{Principal: Principal{OrganizationID: "o", UserID: "u"}}}

	host := http.NewServeMux()
	host.HandleFunc("/own", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("host")) })
	host.Handle("/agent/", http.StripPrefix("/agent", rt.HTTPHandler()))
	host.Handle("/agent/mcp", http.StripPrefix("/agent", rt.MCPHandler()))
	srv := httptest.NewServer(host)
	t.Cleanup(srv.Close)

	post := func(path, body string) *http.Response {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer t")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = res.Body.Close() })
		return res
	}

	res := post("/agent/v1/invocations", `{"input":"mounted"}`)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d", res.StatusCode)
	}
	var got struct {
		Invocation Invocation `json:"invocation"`
	}
	if err := json.NewDecoder(res.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.Invocation.Status != "completed" || got.Invocation.UserID != "u" || got.Invocation.Steps[0].Content != "mounted" {
		t.Fatalf("invocation %+v", got.Invocation)
	}

	res = post("/agent/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("mcp status %d", res.StatusCode)
	}

	own, err := http.Get(srv.URL + "/own")
	if err != nil {
		t.Fatal(err)
	}
	defer own.Body.Close()
	if own.StatusCode != http.StatusOK {
		t.Fatalf("host route %d", own.StatusCode)
	}
}
