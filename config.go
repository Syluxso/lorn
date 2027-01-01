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
}

// RunSpec is one named run. Turns lists turn names in order.
type RunSpec struct {
	Model string   `yaml:"model"`
	Turns []string `yaml:"turns"`
}

// TurnSpec is one named turn. Model overrides the run model when it is set.
type TurnSpec struct {
	Model  string `yaml:"model"`
	System string `yaml:"system"`
}

// Config is the live runtime config. Change it while the process runs.
type Config struct {
	Async  DriverConfig        `yaml:"async"`
	Memory DriverConfig        `yaml:"memory"`
	Runs   map[string]RunSpec  `yaml:"runs"`
	Turns  map[string]TurnSpec `yaml:"turns"`
}

// DefaultConfig is the zero-setup local path. Both drivers are SQLite.
// The model name "echo" uses the built-in echo client.
func DefaultConfig() Config {
	return Config{
		Async:  DriverConfig{Driver: "sqlite", DSN: "lorn-async.db"},
		Memory: DriverConfig{Driver: "sqlite", DSN: "lorn.db"},
		Runs: map[string]RunSpec{
			"agent": {Model: "echo", Turns: []string{"reply"}},
		},
		Turns: map[string]TurnSpec{
			"reply": {},
		},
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
	if cfg.Runs == nil {
		cfg.Runs = DefaultConfig().Runs
	}
	if cfg.Turns == nil {
		cfg.Turns = DefaultConfig().Turns
	}
	return cfg, nil
}
