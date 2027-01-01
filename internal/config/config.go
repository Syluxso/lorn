// Package config holds Lorn's defaults and loads lorn.yaml.
package config

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/modes"
)

// Default is the zero-setup local path. Both drivers are SQLite.
// The model name "echo" uses the built-in echo client.
// MaxLoops caps model calls when a tool policy is on. Mode none ignores it.
func Default() core.Config {
	return core.Config{
		Async:       core.DriverConfig{Driver: "sqlite", DSN: "lorn-async.db"},
		Memory:      core.DriverConfig{Driver: "sqlite", DSN: "lorn.db"},
		Runtime:     core.RuntimeConfig{Driver: "none", Interval: "250ms", Lease: "30s", MaxAttempts: 3, Await: "50s"},
		HTTP:        core.HTTPConfig{HeaderTimeout: "5s", ReadTimeout: "15s", WriteTimeout: "60s", IdleTimeout: "60s", MaxBytes: 1 << 20},
		Compression: core.CompressionConfig{Driver: "none"},
		Usage:       core.UsageConfig{Driver: "none", Missing: "ignore", Fields: []string{"input", "output", "total"}},
		MaxLoops:    8,
		Invocations: map[string]core.InvocationSpec{
			"agent": {Model: "echo", Steps: []string{"reply"}},
		},
		Steps: map[string]core.StepSpec{
			"reply": {},
		},
		Models: map[string]core.ModelSpec{
			"echo":   {Driver: "echo"},
			"openai": {Driver: "openai", BaseURL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY", Model: envOr("OPENAI_MODEL", "gpt-6-luna"), Timeout: "60s"},
			"grok":   {Driver: "grok", BaseURL: "https://api.x.ai/v1", APIKeyEnv: "XAI_API_KEY", Model: envOr("XAI_MODEL", "grok-4.7"), Timeout: "60s"},
			"claude": {Driver: "claude", BaseURL: "https://api.anthropic.com", APIKeyEnv: "ANTHROPIC_API_KEY", Model: envOr("ANTHROPIC_MODEL", "claude-sonnet-5-6"), Timeout: "60s"},
		},
		Modes: modes.Builtin(),
	}
}

// Load reads a YAML file. Missing fields keep the default values.
func Load(path string) (core.Config, error) {
	cfg := Default()
	if path == "" {
		return cfg, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return core.Config{}, err
	}
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return core.Config{}, fmt.Errorf("lorn: config: %w", err)
	}
	if cfg.Invocations == nil {
		cfg.Invocations = Default().Invocations
	}
	if cfg.Steps == nil {
		cfg.Steps = Default().Steps
	}
	if cfg.Models == nil {
		cfg.Models = Default().Models
	}
	if cfg.MaxLoops == 0 {
		cfg.MaxLoops = 8
	}
	if cfg.Compression.Driver == "" {
		cfg.Compression.Driver = "none"
	}
	if cfg.Usage.Driver == "" {
		cfg.Usage.Driver = "none"
	}
	if cfg.Usage.Missing == "" {
		cfg.Usage.Missing = "ignore"
	}
	if len(cfg.Usage.Fields) == 0 {
		cfg.Usage.Fields = []string{"input", "output", "total"}
	}
	if cfg.Runtime.Lease == "" {
		cfg.Runtime.Lease = "30s"
	}
	if cfg.Runtime.MaxAttempts == 0 {
		cfg.Runtime.MaxAttempts = 3
	}
	if cfg.Runtime.Await == "" {
		cfg.Runtime.Await = "50s"
	}
	if cfg.HTTP.HeaderTimeout == "" {
		cfg.HTTP.HeaderTimeout = "5s"
	}
	if cfg.HTTP.ReadTimeout == "" {
		cfg.HTTP.ReadTimeout = "15s"
	}
	if cfg.HTTP.WriteTimeout == "" {
		cfg.HTTP.WriteTimeout = "60s"
	}
	if cfg.HTTP.IdleTimeout == "" {
		cfg.HTTP.IdleTimeout = "60s"
	}
	if cfg.HTTP.MaxBytes == 0 {
		cfg.HTTP.MaxBytes = 1 << 20
	}
	cfg.Modes = modes.Merge(modes.Builtin(), cfg.Modes)
	applyModelEnv(&cfg)
	return cfg, nil
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func applyModelEnv(cfg *core.Config) {
	set := func(name, key string) {
		v := strings.TrimSpace(os.Getenv(key))
		if v == "" || cfg.Models == nil {
			return
		}
		spec := cfg.Models[name]
		spec.Model = v
		cfg.Models[name] = spec
	}
	set("openai", "OPENAI_MODEL")
	set("grok", "XAI_MODEL")
	set("claude", "ANTHROPIC_MODEL")
}
