package lorn

import (
	"fmt"
	"strings"
)

func policyRank(policy string) (int, error) {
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

// tighten applies one requested value. Zero inherits the ceiling.
// A positive request above the ceiling is refused.
// When zeroCeilingUnlimited is set, a ceiling of zero means no cap.
func tighten(ceiling, requested int, zeroCeilingUnlimited bool) (int, error) {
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

func chainLimit(ceiling int, levels []int, zeroCeilingUnlimited bool) (int, error) {
	cur := ceiling
	for _, level := range levels {
		next, err := tighten(cur, level, zeroCeilingUnlimited)
		if err != nil {
			return 0, err
		}
		cur = next
	}
	return cur, nil
}

func toolsSubset(child, parent []string) bool {
	if len(parent) == 0 {
		return true
	}
	if len(child) == 0 {
		return false
	}
	for _, name := range child {
		if !contains(parent, name) {
			return false
		}
	}
	return true
}
