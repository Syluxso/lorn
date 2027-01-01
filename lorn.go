package lorn

import (
	"fmt"
	"strings"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/compression"
	"github.com/Syluxso/lorn/internal/config"
	"github.com/Syluxso/lorn/internal/modes"
	"github.com/Syluxso/lorn/llm"
	"github.com/Syluxso/lorn/tools"
)

// The names below are core's, re-exported so most callers import only lorn.

// Records.
type (
	RunRecord      = core.RunRecord
	StepRecord     = core.StepRecord
	Invocation     = core.Invocation
	Step           = core.Step
	Trace          = core.Trace
	Usage          = core.Usage
	Message        = core.Message
	OwnerQuery     = core.OwnerQuery
	EnqueueRequest = core.EnqueueRequest
)

// Identity and scope.
type (
	Identity  = core.Identity
	Principal = core.Principal
	Caller    = core.Caller
	Auth      = core.Auth
	TokenAuth = core.TokenAuth
	Scope     = core.Scope
)

// Drivers and their capabilities.
type (
	Async        = core.Async
	Memory       = core.Memory
	ContextStore = core.ContextStore
	AsyncOpener  = core.AsyncOpener

	Canceler          = core.Canceler
	StepFencer        = core.StepFencer
	ConversationStore = core.ConversationStore
	SummaryStore      = core.SummaryStore
	MemoryOpener      = core.MemoryOpener
	DriverConfig      = core.DriverConfig
)

// Models and tools.
type (
	LLM              = core.LLM
	LLMOpener        = core.LLMOpener
	Completion       = core.Completion
	CompletionResult = core.CompletionResult
	ToolCall         = core.ToolCall
	ToolDef          = core.ToolDef
	Tool             = core.Tool
	ModelSpec        = core.ModelSpec
	ModelPlan        = core.ModelPlan
)

// Extension points.
type (
	Compactor         = core.Compactor
	CompressionOpener = core.CompressionOpener
	UsageCounter      = core.UsageCounter
	Processor         = core.Processor
	ProcessorOpener   = core.ProcessorOpener
	Exec              = core.Exec
)

// Progress and conversations.
type (
	Event        = core.Event
	ProgressFunc = core.ProgressFunc
	TitleFunc    = core.TitleFunc
	TitleRequest = core.TitleRequest
	Conversation = core.Conversation
)

// Event kinds.
const (
	EventStatus = core.EventStatus
	EventStep   = core.EventStep
	EventUsage  = core.EventUsage
)

// Config.
type (
	Config            = core.Config
	InvocationSpec    = core.InvocationSpec
	StepSpec          = core.StepSpec
	RuntimeConfig     = core.RuntimeConfig
	SecurityConfig    = core.SecurityConfig
	HTTPConfig        = core.HTTPConfig
	CompressionConfig = core.CompressionConfig
	UsageConfig       = core.UsageConfig
	Mode              = core.Mode
	ChildrenConfig    = core.ChildrenConfig

	ConversationsConfig = core.ConversationsConfig
)

// Errors.
var (
	ErrEmpty           = core.ErrEmpty
	ErrNotFound        = core.ErrNotFound
	ErrUnauthenticated = core.ErrUnauthenticated
	ErrForbidden       = core.ErrForbidden
	ErrLeaseLost       = core.ErrLeaseLost
	ErrCancelled       = core.ErrCancelled
	ErrFinished        = core.ErrFinished
)

// Registries and hooks.
var (
	RegisterAsync       = core.RegisterAsync
	RegisterMemory      = core.RegisterMemory
	RegisterLLM         = core.RegisterLLM
	RegisterTool        = core.RegisterTool
	UnregisterTool      = core.UnregisterTool
	RegisterCompression = core.RegisterCompression
	RegisterUsage       = core.RegisterUsage
	RegisterProcessor   = core.RegisterProcessor
	RegisterCredentials = core.RegisterCredentials
	RegisterModelHook   = core.RegisterModelHook
	IdentityFrom        = core.IdentityFrom
	Credential          = core.Credential
)

// Echo repeats the last user message. It is the default local model.
type Echo = llm.Echo

// WindowCompression keeps the last Limit messages. It is registered as "window".
type WindowCompression = compression.Window

// EchoTool is the optional starter tool. It returns its arguments as JSON.
type EchoTool = tools.Echo

// RegisterBasicTools registers the optional starter tools.
func RegisterBasicTools() { tools.RegisterBasic() }

// DefaultConfig is the zero-setup local path: SQLite for both drivers and the echo model.
// Import github.com/Syluxso/lorn/sqlite to use it.
func DefaultConfig() Config { return config.Default() }

// LoadConfig reads a YAML file. Missing fields keep the default values.
func LoadConfig(path string) (Config, error) { return config.Load(path) }

// BuiltinModes returns chat, judge, servitor, and blind.
func BuiltinModes() map[string]Mode { return modes.Builtin() }

// ParseContextFlag reads a CLI true or false value. Empty means unset.
func ParseContextFlag(raw string) (*bool, error) {
	switch strings.TrimSpace(raw) {
	case "":
		return nil, nil
	case "true":
		return core.BoolPtr(true), nil
	case "false":
		return core.BoolPtr(false), nil
	default:
		return nil, fmt.Errorf("lorn: context must be true or false")
	}
}

// driverImports names the package that registers each built-in driver,
// so an unknown driver error can say what to import.
var driverImports = map[string]string{
	"sqlite":   "github.com/Syluxso/lorn/sqlite",
	"postgres": "github.com/Syluxso/lorn/postgres",
	"kafka":    "github.com/Syluxso/lorn/kafka",
}

func unknownDriver(kind, name string) error {
	name = strings.ToLower(strings.TrimSpace(name))
	if pkg, ok := driverImports[name]; ok {
		return fmt.Errorf("lorn: %s driver %q is not registered; import _ %q", kind, name, pkg)
	}
	return fmt.Errorf("lorn: unknown %s driver %q", kind, name)
}
