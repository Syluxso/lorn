// Package limits resolves tool policies and the lower-only limits a child inherits.
package limits

import (
	"fmt"
	"slices"
	"strings"

	"github.com/Syluxso/lorn/core"
)

// PolicyRank orders tool policies so a child can never exceed its parent.
func PolicyRank(policy string) (int, error) {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "", "none":
		return 0, nil
	case "sequential":
		return 1, nil
	case "parallel", "auto":
		return 2, nil
	case "required":
		return 3, nil
	default:
		return 0, fmt.Errorf("lorn: unknown tool policy %q", policy)
	}
}

// ResolveToolPolicy picks one policy. The enqueue value wins, then the invocation, then the mode.
// An empty value is none.
func ResolveToolPolicy(req, turn, mode string) (string, error) {
	raw := FirstNonEmpty(req, turn, mode)
	policy := strings.ToLower(strings.TrimSpace(raw))
	switch policy {
	case "":
		return "none", nil
	case "none", "auto", "required", "sequential", "parallel":
		return policy, nil
	default:
		return "", fmt.Errorf("lorn: unknown tool policy %q", raw)
	}
}

// Tighten applies one requested value. Zero inherits the ceiling.
// A positive request above the ceiling is refused.
// When zeroCeilingUnlimited is set, a ceiling of zero means no cap.
func Tighten(ceiling, requested int, zeroCeilingUnlimited bool) (int, error) {
	if requested == 0 {
		return ceiling, nil
	}
	if requested < 0 {
		return 0, fmt.Errorf("lorn: limit %d is negative", requested)
	}
	if ceiling == 0 && !zeroCeilingUnlimited {
		return 0, fmt.Errorf("lorn: limit %d is above the ceiling 0", requested)
	}
	if ceiling > 0 && requested > ceiling {
		return 0, fmt.Errorf("lorn: limit %d is above the ceiling %d", requested, ceiling)
	}
	return requested, nil
}

// Chain applies each level in order, so every level can only lower the limit.
func Chain(ceiling int, levels []int, zeroCeilingUnlimited bool) (int, error) {
	cur := ceiling
	for _, level := range levels {
		next, err := Tighten(cur, level, zeroCeilingUnlimited)
		if err != nil {
			return 0, err
		}
		cur = next
	}
	return cur, nil
}

// ToolsSubset reports whether child names only tools the parent allows.
// An empty parent list allows every tool. An empty child list asks for every tool.
func ToolsSubset(child, parent []string) bool {
	if len(parent) == 0 {
		return true
	}
	if len(child) == 0 {
		return false
	}
	for _, name := range child {
		if !slices.Contains(parent, name) {
			return false
		}
	}
	return true
}

// MaxLoops returns the model-call limit for one run.
// The run's own value wins, then config, then 8.
func MaxLoops(cfg *core.Config, rec core.RunRecord) int {
	if rec.MaxLoops > 0 {
		return rec.MaxLoops
	}
	if cfg != nil && cfg.MaxLoops > 0 {
		return cfg.MaxLoops
	}
	return 8
}

// FirstNonEmpty returns the first value that is not blank.
func FirstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
