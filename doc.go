// Package lorn is a headless Go agent runtime.
//
// A turn is the unit a caller submits. A step is one model call inside that turn.
// A run is the internal execution record for the turn: queued, claimed, completed.
// Callers see a turn. They see a run only when they ask for the trace.
//
// Async drivers move runs. Memory drivers store steps. Config names the turns
// and the steps, and it chooses which model handles each step.
//
// The default drivers are SQLite. Byzantine can import this module.
// Lorn does not import byz-agent, byz-chat, or byz-platform.
package lorn
