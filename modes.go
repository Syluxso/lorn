package lorn

import (
	"fmt"
	"strings"

	"github.com/Syluxso/lorn/internal/limits"
)

// modeAndContext resolves the mode name and whether context is on for a new invocation.
// A child must name its mode. Context is the request, then the invocation, then the mode, then on.
func (rt *Runtime) modeAndContext(spec InvocationSpec, req EnqueueRequest) (string, bool, error) {
	name := req.Mode
	if req.ParentID == "" {
		name = limits.FirstNonEmpty(req.Mode, spec.Mode)
	} else if strings.TrimSpace(req.Mode) == "" {
		return "", false, fmt.Errorf("lorn: child invocation needs a mode")
	}
	var mode Mode
	if name != "" {
		var ok bool
		mode, ok = rt.cfg.Modes[name]
		if !ok {
			return "", false, fmt.Errorf("lorn: unknown mode %q", name)
		}
	}
	on := true
	if mode.Context != nil {
		on = *mode.Context
	}
	if spec.Context != nil {
		on = *spec.Context
	}
	if req.Context != nil {
		on = *req.Context
	}
	return name, on, nil
}

// liveMode reads a mode from the live config. An empty name is the zero mode.
func (rt *Runtime) liveMode(name string) (Mode, error) {
	if name == "" {
		return Mode{}, nil
	}
	mode, ok := rt.cfg.Modes[name]
	if !ok {
		return Mode{}, fmt.Errorf("lorn: unknown mode %q", name)
	}
	return mode, nil
}
