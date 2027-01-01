// Package core holds the contract Lorn shares with its drivers and its hosts.
//
// It has the records, the interfaces a driver or host implements, the errors,
// and the registries that config uses to pick a driver by name.
// It imports only the standard library.
//
// Most callers never import core directly: the lorn package re-exports every
// name here. Import core when you write a driver, so your package does not
// depend on the facade.
package core
