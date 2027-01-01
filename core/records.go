package core

// RunRecord is the internal execution of one invocation.
// The run id and the invocation id are the same value.
type RunRecord struct {
	ID               string
	Invocation       string
	Status           string
	Input            string
	Model            string
	OrganizationID   string
	TenantID         string
	UserID           string
	Error            string
	Mode             string
	Context          *bool
	MaxLoops         int
	ToolPolicy       string
	EntityID         string
	Owner            map[string]string
	Compression      string
	CompressionLimit int
	UsageDriver      string
	Usage            Usage
	ParentID         string
	ParentType       string
	Inherited        []Message
	ConversationID   string
	Depth            int
	TreeID           string
	TreeCalls        int
	MaxAttempts      int
	LeaseSeconds     int
	LeaseUntil       int64
	WorkerID         string
	Attempt          int
	TextProtocol     bool
	Fence            string
	MaxChildDepth    int
	MaxChildren      int
	TreeBudget       int
	GroupIDs         []string
	Platform         bool
	CallerClient     string
	CallerKind       string
	Roles            []string
	Claims           map[string]string
}

// Identity rebuilds the principal and caller stored on the run.
func (rec RunRecord) Identity() Identity {
	return Identity{
		Principal: Principal{
			UserID:         rec.UserID,
			GroupIDs:       append([]string(nil), rec.GroupIDs...),
			TenantID:       rec.TenantID,
			OrganizationID: rec.OrganizationID,
			Platform:       rec.Platform,
		},
		Caller: Caller{ClientID: rec.CallerClient, Kind: rec.CallerKind},
		Roles:  append([]string(nil), rec.Roles...),
		Claims: CloneClaims(rec.Claims),
	}.Normalized()
}

// SetIdentity copies the principal and caller onto the run.
func (rec *RunRecord) SetIdentity(id Identity) {
	id = id.Normalized()
	rec.OrganizationID = id.OrganizationID
	rec.TenantID = id.TenantID
	rec.UserID = id.UserID
	rec.Platform = id.Principal.Platform
	rec.GroupIDs = append([]string(nil), id.Principal.GroupIDs...)
	rec.CallerClient = id.Caller.ClientID
	rec.CallerKind = id.Caller.Kind
	rec.Roles = append([]string(nil), id.Roles...)
	rec.Claims = CloneClaims(id.Claims)
}

// StepRecord is one stored model call or tool result inside an invocation.
type StepRecord struct {
	ID           string
	InvocationID string
	Seq          int
	Name         string
	Role         string
	Content      string
	Model        string
	UserID       string
	EntityID     string
	Owner        map[string]string
	Usage        Usage
	ParentID     string
	ParentType   string
	ToolCalls    []ToolCall
	CallID       string
	CallerClient string
	CallerKind   string
	// Attempt is the run attempt that wrote the step. A StepFencer refuses an older one.
	Attempt int
}

// Invocation is the public view of one enqueued invocation and its steps.
type Invocation struct {
	ID             string            `json:"id"`
	Name           string            `json:"name"`
	Status         string            `json:"status"`
	Input          string            `json:"input"`
	Model          string            `json:"model,omitempty"`
	Mode           string            `json:"mode,omitempty"`
	Context        *bool             `json:"context,omitempty"`
	OrganizationID string            `json:"organizationId,omitempty"`
	TenantID       string            `json:"tenantId,omitempty"`
	UserID         string            `json:"userId,omitempty"`
	EntityID       string            `json:"entityId,omitempty"`
	Owner          map[string]string `json:"owner,omitempty"`
	Usage          Usage             `json:"usage,omitzero"`
	ParentID       string            `json:"parentId,omitempty"`
	ParentType     string            `json:"parentType,omitempty"`
	Principal      Principal         `json:"principal,omitzero"`
	Caller         Caller            `json:"caller,omitzero"`
	Roles          []string          `json:"roles,omitempty"`
	Claims         map[string]string `json:"claims,omitempty"`
	Steps          []Step            `json:"steps"`
}

// Step is one model call or tool result inside an invocation.
type Step struct {
	ID           string            `json:"id"`
	Seq          int               `json:"seq"`
	Name         string            `json:"name"`
	Role         string            `json:"role"`
	Content      string            `json:"content"`
	Model        string            `json:"model"`
	UserID       string            `json:"userId,omitempty"`
	EntityID     string            `json:"entityId,omitempty"`
	Owner        map[string]string `json:"owner,omitempty"`
	Usage        Usage             `json:"usage,omitzero"`
	ParentID     string            `json:"parentId,omitempty"`
	ParentType   string            `json:"parentType,omitempty"`
	ToolCalls    []ToolCall        `json:"toolCalls,omitempty"`
	CallID       string            `json:"callId,omitempty"`
	CallerClient string            `json:"callerClient,omitempty"`
	CallerKind   string            `json:"callerKind,omitempty"`
}

// Trace is the internal run for an invocation. Callers ask for it on purpose.
type Trace struct {
	RunID        string `json:"runId"`
	InvocationID string `json:"invocationId"`
	Status       string `json:"status"`
	Error        string `json:"error,omitempty"`
	Usage        Usage  `json:"usage,omitzero"`
}

// Usage is a token count for one call or a roll-up.
type Usage struct {
	Input  int `json:"input,omitempty"`
	Output int `json:"output,omitempty"`
	Total  int `json:"total,omitempty"`
}

// Empty reports that no count was recorded.
func (u Usage) Empty() bool { return u.Input == 0 && u.Output == 0 && u.Total == 0 }

// Add returns the sum of two counts.
func (u Usage) Add(o Usage) Usage {
	return Usage{Input: u.Input + o.Input, Output: u.Output + o.Output, Total: u.Total + o.Total}
}

// Message is one chat message sent to a model.
type Message struct {
	Role    string
	Content string
}

// OwnerQuery selects runs by optional owner fields. Empty fields do not filter.
type OwnerQuery struct {
	TenantID     string
	UserID       string
	EntityID     string
	Owner        map[string]string
	CallerClient string
	CallerKind   string
}

// EnqueueRequest starts one invocation.
// Identity comes from the host's code, never from a request body or a model.
type EnqueueRequest struct {
	Invocation       string
	Input            string
	Model            string
	Mode             string
	Context          *bool
	MaxLoops         int
	ToolPolicy       string
	EntityID         string
	Owner            map[string]string
	Compression      string
	CompressionLimit int
	Usage            string
	Identity         Identity
	ParentID         string
	ParentType       string
	InheritContext   *bool
	Wait             *bool
	ParentMessages   []Message
	ConversationID   string
	MaxChildDepth    int
	MaxChildren      int
	TreeBudget       int
	LeaseSeconds     int
	MaxAttempts      int
}

// CloneClaims copies a claims map. An empty map returns nil.
func CloneClaims(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
