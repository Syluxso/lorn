package core

// Config is the live runtime config. Change it while the process runs.
// Build it in code, or load lorn.yaml with lorn.LoadConfig.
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
	Conversations ConversationsConfig       `yaml:"conversations"`
}

// ConversationsConfig sets how conversations are titled.
// TitleModel asks that model for a title after a conversation's first exchange.
// Empty leaves titling to the host's Runtime.Title hook, or off.
type ConversationsConfig struct {
	TitleModel string `yaml:"titleModel"`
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

// RuntimeConfig selects the optional long-running queue processor.
// Driver "none" is the default. "poll" is the built-in. Any other name is a registered processor.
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

// CompressionConfig selects a strategy. Driver none is the default.
// Built in: window keeps the last Limit messages; summary has the model
// summarise the older messages. Model is the summary model; empty uses the run's model.
type CompressionConfig struct {
	Driver string `yaml:"driver"`
	Limit  int    `yaml:"limit"`
	Model  string `yaml:"model"`
}

// UsageConfig selects how token counts are recorded.
// Driver none stores nothing. Missing ignore leaves gaps at zero.
// Missing estimate fills a zero result from text length.
type UsageConfig struct {
	Driver  string   `yaml:"driver"`
	Missing string   `yaml:"missing"`
	Fields  []string `yaml:"fields"`
}

// Mode is a named preset for one invocation. It fills defaults. It does not add a second loop.
type Mode struct {
	Context    *bool          `yaml:"context" json:"context,omitempty"`
	System     string         `yaml:"system" json:"system,omitempty"`
	Tools      []string       `yaml:"tools" json:"tools,omitempty"`
	Output     string         `yaml:"output" json:"output,omitempty"`
	Model      string         `yaml:"model" json:"model,omitempty"`
	ToolPolicy string         `yaml:"toolPolicy" json:"toolPolicy,omitempty"`
	Children   ChildrenConfig `yaml:"children" json:"children,omitempty"`
}

// ChildrenConfig is the mode gate for lorn.spawn.
// Enabled must be true. Empty mode or model lists refuse every child.
type ChildrenConfig struct {
	Enabled        bool     `yaml:"enabled" json:"enabled,omitempty"`
	Modes          []string `yaml:"modes" json:"modes,omitempty"`
	Models         []string `yaml:"models" json:"models,omitempty"`
	MaxDepth       int      `yaml:"maxDepth" json:"maxDepth,omitempty"`
	MaxChildren    int      `yaml:"maxChildren" json:"maxChildren,omitempty"`
	InheritContext *bool    `yaml:"inheritContext" json:"inheritContext,omitempty"`
}

// BoolPtr returns a pointer to v. Config uses *bool for "unset".
func BoolPtr(v bool) *bool { return &v }
