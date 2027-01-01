package lorn

import (
	"fmt"
	"os"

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

// TurnSpec is one named turn. Steps lists step names in order.
type TurnSpec struct {
	Model      string           `yaml:"model"`
	Steps      []string         `yaml:"steps"`
	Envelope   string           `yaml:"envelope"`
	Context    *bool            `yaml:"context"`
	MaxLoops   int              `yaml:"maxLoops"`
	ToolMode   string           `yaml:"toolMode"`
	Compaction CompactionConfig `yaml:"compaction"`
	Usage      string           `yaml:"usage"`
}

// StepSpec is one named step. Model overrides the turn model when it is set.
type StepSpec struct {
	Model  string `yaml:"model"`
	System string `yaml:"system"`
}

// ModelSpec assigns one model name to a driver. Change it while the process runs.
type ModelSpec struct {
	Driver    string `yaml:"driver"`
	BaseURL   string `yaml:"baseUrl"`
	APIKeyEnv string `yaml:"apiKeyEnv"`
	Model     string `yaml:"model"`
	Timeout   string `yaml:"timeout"`
}

// ProcessorConfig selects the optional long-running queue processor.
// Driver "none" is the default. "poll" is the built-in. Any other name is a registered processor.
type ProcessorConfig struct {
	Driver   string `yaml:"driver"`
	Interval string `yaml:"interval"`
}

// Config is the live runtime config. Change it while the process runs.
type Config struct {
	Async      DriverConfig         `yaml:"async"`
	Memory     DriverConfig         `yaml:"memory"`
	Processor  ProcessorConfig      `yaml:"processor"`
	Turns      map[string]TurnSpec  `yaml:"turns"`
	Steps      map[string]StepSpec  `yaml:"steps"`
	Models     map[string]ModelSpec `yaml:"models"`
	Envelopes  map[string]Envelope  `yaml:"envelopes"`
	MaxLoops   int                  `yaml:"maxLoops"`
	Compaction CompactionConfig     `yaml:"compaction"`
	Usage      UsageConfig          `yaml:"usage"`
}

// DefaultConfig is the zero-setup local path. Both drivers are SQLite.
// The model name "echo" uses the built-in echo client.
// MaxLoops caps model calls when a tool mode is on. Mode none ignores it.
func DefaultConfig() Config {
	return Config{
		Async:      DriverConfig{Driver: "sqlite", DSN: "lorn-async.db"},
		Memory:     DriverConfig{Driver: "sqlite", DSN: "lorn.db"},
		Processor:  ProcessorConfig{Driver: "none", Interval: "250ms"},
		Compaction: CompactionConfig{Driver: "none"},
		Usage:      UsageConfig{Driver: "none", Missing: "ignore", Fields: []string{"input", "output", "total"}},
		MaxLoops:   8,
		Turns: map[string]TurnSpec{
			"agent": {Model: "echo", Steps: []string{"reply"}},
		},
		Steps: map[string]StepSpec{
			"reply": {},
		},
		Models: map[string]ModelSpec{
			"echo":   {Driver: "echo"},
			"openai": {Driver: "openai", BaseURL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY", Model: "gpt-4o-mini", Timeout: "60s"},
			"grok":   {Driver: "grok", BaseURL: "https://api.x.ai/v1", APIKeyEnv: "XAI_API_KEY", Model: "grok-4", Timeout: "60s"},
			"claude": {Driver: "claude", BaseURL: "https://api.anthropic.com", APIKeyEnv: "ANTHROPIC_API_KEY", Model: "claude-sonnet-4-5", Timeout: "60s"},
		},
		Envelopes: BuiltinEnvelopes(),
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
	if cfg.Turns == nil {
		cfg.Turns = DefaultConfig().Turns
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
	if cfg.Compaction.Driver == "" {
		cfg.Compaction.Driver = "none"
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
	cfg.Envelopes = mergeEnvelopes(BuiltinEnvelopes(), cfg.Envelopes)
	return cfg, nil
}
