// Package lorn is a headless, async agent runtime.
//
// An invocation is the unit a caller enqueues. A step is one model call inside that invocation.
// A run is the internal execution record for the invocation: queued, claimed, completed.
// Callers see an invocation. They see a run only when they ask for the trace.
//
// This package is the facade. Open a Runtime, then Enqueue, Await, Get, and Trace.
// Mount Runtime.HTTPHandler and Runtime.MCPHandler on your own server, or run the
// ready-made program in cmd/lorn.
//
// Queue and store drivers are separate packages that register themselves when imported.
// Import only the ones you use:
//
//	import _ "github.com/Syluxso/lorn/sqlite"   // the default config needs this
//	import _ "github.com/Syluxso/lorn/postgres" // memory.driver: postgres
//	import _ "github.com/Syluxso/lorn/kafka"    // async.driver: kafka
//
// Every type and registry here is an alias of package core, which drivers import instead.
package lorn
