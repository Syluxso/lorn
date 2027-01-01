// Package codec holds the column encodings and the queue signature shared by Lorn's drivers.
package codec

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/Syluxso/lorn/core"
)

// EncodeOwner stores an owner map as JSON. An empty map is "".
func EncodeOwner(owner map[string]string) string {
	if len(owner) == 0 {
		return ""
	}
	raw, err := json.Marshal(owner)
	if err != nil {
		return ""
	}
	return string(raw)
}

// DecodeOwner reads EncodeOwner's output.
func DecodeOwner(raw string) map[string]string {
	if raw == "" {
		return nil
	}
	var owner map[string]string
	if err := json.Unmarshal([]byte(raw), &owner); err != nil {
		return nil
	}
	return owner
}

// EncodeMessages stores messages as JSON. An empty list is "".
func EncodeMessages(msgs []core.Message) string {
	if len(msgs) == 0 {
		return ""
	}
	raw, err := json.Marshal(msgs)
	if err != nil {
		return ""
	}
	return string(raw)
}

// DecodeMessages reads EncodeMessages' output.
func DecodeMessages(raw string) []core.Message {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var msgs []core.Message
	if err := json.Unmarshal([]byte(raw), &msgs); err != nil {
		return nil
	}
	return msgs
}

// EncodeCalls stores tool calls as JSON. An empty list is "".
func EncodeCalls(calls []core.ToolCall) string {
	if len(calls) == 0 {
		return ""
	}
	raw, err := json.Marshal(calls)
	if err != nil {
		return ""
	}
	return string(raw)
}

// DecodeCalls reads EncodeCalls' output.
func DecodeCalls(raw string) []core.ToolCall {
	if raw == "" {
		return nil
	}
	var calls []core.ToolCall
	if err := json.Unmarshal([]byte(raw), &calls); err != nil {
		return nil
	}
	return calls
}

// CanonicalToolCalls is the stored text form of structured tool calls.
func CanonicalToolCalls(calls []core.ToolCall) string {
	raw, err := json.Marshal(struct {
		ToolCalls []core.ToolCall `json:"tool_calls"`
	}{ToolCalls: calls})
	if err != nil {
		return ""
	}
	return string(raw)
}

type partyBlob struct {
	GroupIDs     []string          `json:"groupIds,omitempty"`
	Platform     bool              `json:"platform,omitempty"`
	Roles        []string          `json:"roles,omitempty"`
	Claims       map[string]string `json:"claims,omitempty"`
	CallerClient string            `json:"callerClient,omitempty"`
	CallerKind   string            `json:"callerKind,omitempty"`
}

// EncodeParty stores the principal fields that have no column of their own.
func EncodeParty(rec core.RunRecord) string {
	raw, err := json.Marshal(partyBlob{
		GroupIDs: rec.GroupIDs, Platform: rec.Platform, Roles: rec.Roles, Claims: rec.Claims,
		CallerClient: rec.CallerClient, CallerKind: rec.CallerKind,
	})
	if err != nil {
		return "{}"
	}
	return string(raw)
}

// DecodeParty reads EncodeParty's output onto rec.
func DecodeParty(raw string, rec *core.RunRecord) {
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

// Sign is the queue signature over a run's id, input, and principal.
func Sign(key []byte, rec core.RunRecord) string {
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

// SigMatch compares a signature with Sign in constant time.
func SigMatch(key []byte, rec core.RunRecord, sig string) bool {
	want, err := hex.DecodeString(Sign(key, rec))
	got, err2 := hex.DecodeString(sig)
	if err != nil || err2 != nil || len(want) != len(got) {
		return false
	}
	return subtle.ConstantTimeCompare(want, got) == 1
}

// ContextString stores a *bool as "", "true", or "false".
func ContextString(v *bool) string {
	if v == nil {
		return ""
	}
	if *v {
		return "true"
	}
	return "false"
}

// ParseContext reads ContextString's output.
func ParseContext(raw string) *bool {
	switch strings.TrimSpace(raw) {
	case "true":
		return core.BoolPtr(true)
	case "false":
		return core.BoolPtr(false)
	default:
		return nil
	}
}

// BoolInt stores a bool as 0 or 1.
func BoolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

// NullIfEmpty stores "" as SQL NULL.
func NullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// OwnerMatch reports whether have holds every key and value in want.
func OwnerMatch(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}
