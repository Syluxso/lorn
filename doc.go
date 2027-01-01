// Package lorn is a headless Go agent runtime.
//
// An invocation is the unit a caller enqueues. A step is one model call inside that invocation.
// A run is the internal execution record for the invocation: queued, claimed, completed.
// Callers see an invocation. They see a run only when they ask for the trace.
//
// Async drivers move runs. Memory drivers store steps. Config names the invocations
// and the steps, and it chooses which model handles each step.
//
// The default drivers are SQLite.
package lorn
