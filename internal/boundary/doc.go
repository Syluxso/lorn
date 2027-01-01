// Package boundary has no code. Its tests check Lorn's package boundaries:
// the facade and core import no storage driver, core imports only the standard library,
// an embedding program compiles only the drivers it imports, and cmd/ uses no internal
// package but the CLI.
package boundary
