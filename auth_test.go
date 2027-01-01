package lorn

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAuthCanStayOffOrPlugIn(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, testConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	api := httptest.NewServer(Handler(rt))
	defer api.Close()
	res, err := http.Post(api.URL+"/v1/invocations", "application/json", strings.NewReader(`{"input":"open"}`))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("open status %d", res.StatusCode)
	}

	rt.Auth = TokenAuth{Token: "secret", Identity: Identity{TenantID: "t1", UserID: "u1"}}
	req, _ := http.NewRequest(http.MethodPost, api.URL+"/v1/invocations", strings.NewReader(`{"input":"closed"}`))
	req.Header.Set("Content-Type", "application/json")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("missing token status %d", res.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodPost, api.URL+"/v1/invocations", bytes.NewReader([]byte(`{"input":"closed"}`)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer secret")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("token status %d", res.StatusCode)
	}
}

func TestStdioMCP(t *testing.T) {
	rt, err := Open(context.Background(), testConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	in := strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	var out bytes.Buffer
	if err := ServeStdio(context.Background(), rt, in, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "lorn_invocation") {
		t.Fatalf("stdio %s", out.String())
	}
}
