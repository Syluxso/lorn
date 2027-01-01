// Package lorn is a headless Go agent runtime.
//
// A run is a queue record. A turn is one model call inside that run.
// Async drivers move runs. Memory drivers store turns. Config chooses both,
// and it chooses which model handles each turn.
//
// The default drivers are SQLite. Byzantine can import this module.
// Lorn does not import byz-agent, byz-chat, or byz-platform.
package lorn
