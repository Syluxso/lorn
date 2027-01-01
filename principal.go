package lorn

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// ErrUnauthenticated means the host rejected the credentials.
// HTTP and HTTP MCP map it to 401.
var ErrUnauthenticated = errors.New("lorn: unauthenticated")

// ErrForbidden means the host refused the action.
// HTTP and HTTP MCP map it to 403.
var ErrForbidden = errors.New("lorn: forbidden")

// ErrLeaseLost means this worker no longer owns the run.
// It must not write a step or finish the run.
var ErrLeaseLost = errors.New("lorn: lease lost")

// Principal is the party the agent acts as.
// The host supplies every field. Lorn does not invent one.
type Principal struct {
	UserID         string   `json:"userId,omitempty"`
	GroupIDs       []string `json:"groupIds,omitempty"`
	TenantID       string   `json:"tenantId,omitempty"`
	OrganizationID string   `json:"organizationId,omitempty"`
	Platform       bool     `json:"platform,omitempty"`
}

// Caller is who started the run. It is recorded for audit.
// It does not change what the agent may do.
type Caller struct {
	ClientID string `json:"clientId,omitempty"`
	Kind     string `json:"kind,omitempty"`
}

// ModelPlan is one model call chosen for a principal.
type ModelPlan struct {
	Driver  string
	Model   string
	APIKey  string
	BaseURL string
}

type identityCtxKey struct{}
type attemptCtxKey struct{}

// IdentityFrom returns the run principal stored on ctx.
func IdentityFrom(ctx context.Context) (Identity, bool) {
	id, ok := ctx.Value(identityCtxKey{}).(Identity)
	return id, ok
}

func withIdentity(ctx context.Context, id Identity) context.Context {
	return context.WithValue(ctx, identityCtxKey{}, id.normalized())
}

func withAttempt(ctx context.Context, attempt int) context.Context {
	return context.WithValue(ctx, attemptCtxKey{}, attempt)
}

func attemptFrom(ctx context.Context) int {
	n, _ := ctx.Value(attemptCtxKey{}).(int)
	return n
}

var (
	credMu    = make(chan struct{}, 1)
	credHook  func(context.Context, Identity) (string, error)
	modelMu   = make(chan struct{}, 1)
	modelHook func(context.Context, Identity, string) (ModelPlan, error)
)

func init() {
	credMu <- struct{}{}
	modelMu <- struct{}{}
}

// RegisterCredentials sets the hook tools use for an outgoing token.
// The hook receives the run principal. It does not receive the caller header.
// A nil hook clears it.
func RegisterCredentials(fn func(context.Context, Identity) (string, error)) {
	<-credMu
	credHook = fn
	credMu <- struct{}{}
}

// Credential asks the registered hook for an outgoing token.
func Credential(ctx context.Context) (string, error) {
	id, ok := IdentityFrom(ctx)
	if !ok {
		return "", fmt.Errorf("lorn: no credentials")
	}
	<-credMu
	fn := credHook
	credMu <- struct{}{}
	if fn == nil {
		return "", fmt.Errorf("lorn: no credentials")
	}
	return fn(ctx, id)
}

// RegisterModelHook sets the hook that chooses a driver, model, and API key for one run.
// A nil hook keeps the config driver and apiKeyEnv.
func RegisterModelHook(fn func(context.Context, Identity, string) (ModelPlan, error)) {
	<-modelMu
	modelHook = fn
	modelMu <- struct{}{}
}

func lookupModelHook() func(context.Context, Identity, string) (ModelPlan, error) {
	<-modelMu
	fn := modelHook
	modelMu <- struct{}{}
	return fn
}

func (id Identity) normalized() Identity {
	if id.Principal.UserID == "" {
		id.Principal.UserID = id.UserID
	}
	if id.Principal.TenantID == "" {
		id.Principal.TenantID = id.TenantID
	}
	if id.Principal.OrganizationID == "" {
		id.Principal.OrganizationID = id.OrganizationID
	}
	if id.Operator {
		id.Principal.Platform = true
	}
	id.UserID = id.Principal.UserID
	id.TenantID = id.Principal.TenantID
	id.OrganizationID = id.Principal.OrganizationID
	id.Operator = id.Principal.Platform
	return id
}

func identityFromRun(rec RunRecord) Identity {
	return Identity{
		Principal: Principal{
			UserID:         rec.UserID,
			GroupIDs:       append([]string(nil), rec.GroupIDs...),
			TenantID:       rec.TenantID,
			OrganizationID: rec.OrganizationID,
			Platform:       rec.Platform,
		},
		Caller: Caller{ClientID: rec.CallerClient, Kind: rec.CallerKind},
		Roles:  append([]string(nil), rec.Roles...),
		Claims: cloneClaims(rec.Claims),
	}.normalized()
}

func applyIdentity(rec *RunRecord, id Identity) {
	id = id.normalized()
	rec.OrganizationID = id.OrganizationID
	rec.TenantID = id.TenantID
	rec.UserID = id.UserID
	rec.Platform = id.Principal.Platform
	rec.GroupIDs = append([]string(nil), id.Principal.GroupIDs...)
	rec.CallerClient = id.Caller.ClientID
	rec.CallerKind = id.Caller.Kind
	rec.Roles = append([]string(nil), id.Roles...)
	rec.Claims = cloneClaims(id.Claims)
}

func cloneClaims(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

type partyBlob struct {
	GroupIDs     []string          `json:"groupIds,omitempty"`
	Platform     bool              `json:"platform,omitempty"`
	Roles        []string          `json:"roles,omitempty"`
	Claims       map[string]string `json:"claims,omitempty"`
	CallerClient string            `json:"callerClient,omitempty"`
	CallerKind   string            `json:"callerKind,omitempty"`
}

func encodeParty(rec RunRecord) string {
	raw, err := json.Marshal(partyBlob{
		GroupIDs: rec.GroupIDs, Platform: rec.Platform, Roles: rec.Roles, Claims: rec.Claims,
		CallerClient: rec.CallerClient, CallerKind: rec.CallerKind,
	})
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func decodeParty(raw string, rec *RunRecord) {
	var blob partyBlob
	if strings.TrimSpace(raw) != "" {
		_ = json.Unmarshal([]byte(raw), &blob)
	}
	rec.GroupIDs = blob.GroupIDs
	rec.Platform = blob.Platform
	rec.Roles = blob.Roles
	rec.Claims = blob.Claims
	if rec.CallerClient == "" {
		rec.CallerClient = blob.CallerClient
	}
	if rec.CallerKind == "" {
		rec.CallerKind = blob.CallerKind
	}
}

func reaches(id Identity, level string) bool {
	id = id.normalized()
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "", "any":
		return true
	case "user":
		return id.UserID != ""
	case "group":
		return len(id.Principal.GroupIDs) > 0
	case "tenant":
		return id.TenantID != ""
	case "org":
		return id.OrganizationID != ""
	case "platform":
		return id.Principal.Platform
	default:
		return false
	}
}

func toolLevel(t Tool) string {
	type leveled interface{ Level() string }
	if lv, ok := t.(leveled); ok {
		return lv.Level()
	}
	return ""
}

func signRecord(key []byte, rec RunRecord) string {
	mac := hmac.New(sha256.New, key)
	groups := append([]string(nil), rec.GroupIDs...)
	sort.Strings(groups)
	roles := append([]string(nil), rec.Roles...)
	sort.Strings(roles)
	keys := make([]string, 0, len(rec.Claims))
	for k := range rec.Claims {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var claims strings.Builder
	for _, k := range keys {
		claims.WriteString(k)
		claims.WriteByte('=')
		claims.WriteString(rec.Claims[k])
		claims.WriteByte('\n')
	}
	fmt.Fprintf(mac, "%s\n%s\n%s\n%s\n%s\n%t\n%s\n%s\n%s\n%s\n%s",
		rec.ID, rec.Input, rec.OrganizationID, rec.TenantID, rec.UserID, rec.Platform,
		rec.CallerClient, rec.CallerKind, strings.Join(groups, ","), strings.Join(roles, ","), claims.String())
	return hex.EncodeToString(mac.Sum(nil))
}
