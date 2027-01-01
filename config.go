package lorn

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// DriverConfig selects one driver. Driver is "sqlite", "postgres", or "kafka".
type DriverConfig struct {
	Driver  string `yaml:"driver"`
	DSN     string `yaml:"dsn"`
	Brokers string `yaml:"brokers"`
	Topic   string `yaml:"topic"`
	Group   string `yaml:"group"`
}

// InvocationSpec is one named invocation. Steps lists step names in order.
type InvocationSpec struct {
	Model         string            `yaml:"model"`
	Steps         []string          `yaml:"steps"`
	Mode          string            `yaml:"mode"`
	Context       *bool             `yaml:"context"`
	MaxLoops      int               `yaml:"maxLoops"`
	ToolPolicy    string            `yaml:"toolPolicy"`
	Compression   CompressionConfig `yaml:"compression"`
	Usage         string            `yaml:"usage"`
	MaxChildDepth int               `yaml:"maxChildDepth"`
	MaxChildren   int               `yaml:"maxChildren"`
	TreeBudget    int               `yaml:"treeBudget"`
}

// StepSpec is one named step. Model overrides the invocation model when it is set.
type StepSpec struct {
	Model  string `yaml:"model"`
	System string `yaml:"system"`
}

// ModelSpec assigns one model name to a driver. Change it while the process runs.
type ModelSpec struct {
	Driver       string `yaml:"driver"`
	BaseURL      string `yaml:"baseUrl"`
	APIKeyEnv    string `yaml:"apiKeyEnv"`
	APIKey       string `yaml:"-"`
	Model        string `yaml:"model"`
	Timeout      string `yaml:"timeout"`
	TextProtocol bool   `yaml:"textProtocol"`
}

// RuntimeConfig selects the optional long-running queue runtime.
// Driver "none" is the default. "poll" is the built-in. Any other name is a registered runtime.
type RuntimeConfig struct {
	Driver      string `yaml:"driver"`
	Interval    string `yaml:"interval"`
	Lease       string `yaml:"lease"`
	MaxAttempts int    `yaml:"maxAttempts"`
	Await       string `yaml:"await"`
}

// SecurityConfig holds optional host rules. ToolLevels is off by default.
type SecurityConfig struct {
	ToolLevels bool `yaml:"toolLevels"`
}

// HTTPConfig sets server limits. Zero values use the defaults.
type HTTPConfig struct {
	HeaderTimeout string `yaml:"headerTimeout"`
	ReadTimeout   string `yaml:"readTimeout"`
	WriteTimeout  string `yaml:"writeTimeout"`
	IdleTimeout   string `yaml:"idleTimeout"`
	MaxBytes      int64  `yaml:"maxBytes"`
}

// Config is the live runtime config. Change it while the process runs.
type Config struct {
	Async         DriverConfig              `yaml:"async"`
	Memory        DriverConfig              `yaml:"memory"`
	Runtime       RuntimeConfig             `yaml:"runtime"`
	Invocations   map[string]InvocationSpec `yaml:"invocations"`
	Steps         map[string]StepSpec       `yaml:"steps"`
	Models        map[string]ModelSpec      `yaml:"models"`
	Modes         map[string]Mode           `yaml:"modes"`
	MaxLoops      int                       `yaml:"maxLoops"`
	MaxChildDepth int                       `yaml:"maxChildDepth"`
	MaxChildren   int                       `yaml:"maxChildren"`
	TreeBudget    int                       `yaml:"treeBudget"`
	Compression   CompressionConfig         `yaml:"compression"`
	Usage         UsageConfig               `yaml:"usage"`
	HTTP          HTTPConfig                `yaml:"http"`
	Security      SecurityConfig            `yaml:"security"`
}

// DefaultConfig is the zero-setup local path. Both drivers are SQLite.
// The model name "echo" uses the built-in echo client.
// MaxLoops caps model calls when a tool policy is on. Mode none ignores it.
func DefaultConfig() Config {
	return Config{
		Async:       DriverConfig{Driver: "sqlite", DSN: "lorn-async.db"},
		Memory:      DriverConfig{Driver: "sqlite", DSN: "lorn.db"},
		Runtime:     RuntimeConfig{Driver: "none", Interval: "250ms", Lease: "30s", MaxAttempts: 3, Await: "50s"},
		HTTP:        HTTPConfig{HeaderTimeout: "5s", ReadTimeout: "15s", WriteTimeout: "60s", IdleTimeout: "60s", MaxBytes: 1 << 20},
		Compression: CompressionConfig{Driver: "none"},
		Usage:       UsageConfig{Driver: "none", Missing: "ignore", Fields: []string{"input", "output", "total"}},
		MaxLoops:    8,
		Invocations: map[string]InvocationSpec{
			"agent": {Model: "echo", Steps: []string{"reply"}},
		},
		Steps: map[string]StepSpec{
			"reply": {},
		},
		Models: map[string]ModelSpec{
			"echo":   {Driver: "echo"},
			"openai": {Driver: "openai", BaseURL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY", Model: envOr("OPENAI_MODEL", "gpt-6-luna"), Timeout: "60s"},
			"grok":   {Driver: "grok", BaseURL: "https://api.x.ai/v1", APIKeyEnv: "XAI_API_KEY", Model: envOr("XAI_MODEL", "grok-4.7"), Timeout: "60s"},
			"claude": {Driver: "claude", BaseURL: "https://api.anthropic.com", APIKeyEnv: "ANTHROPIC_API_KEY", Model: envOr("ANTHROPIC_MODEL", "claude-sonnet-5-6"), Timeout: "60s"},
		},
		Modes: BuiltinModes(),
	}
}

// LoadConfig reads a YAML file. Missing fields keep the default values.
func LoadConfig(path string) (Config, error) {
	cfg := DefaultConfig()
	if path == "" {
		return cfg, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return Config{}, fmt.Errorf("lorn: config: %w", err)
	}
	if cfg.Invocations == nil {
		cfg.Invocations = DefaultConfig().Invocations
	}
	if cfg.Steps == nil {
		cfg.Steps = DefaultConfig().Steps
	}
	if cfg.Models == nil {
		cfg.Models = DefaultConfig().Models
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
	cfg.Modes = mergeModes(BuiltinModes(), cfg.Modes)
	applyModelEnv(&cfg)
	return cfg, nil
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func applyModelEnv(cfg *Config) {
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
