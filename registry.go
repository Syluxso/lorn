package lorn

import (
	"context"
	"strings"
	"sync"
)

// AsyncOpener builds an async driver from config.
type AsyncOpener func(ctx context.Context, cfg DriverConfig) (Async, error)

// MemoryOpener builds a memory driver from config.
type MemoryOpener func(ctx context.Context, cfg DriverConfig) (Memory, error)

var (
	registryMu    sync.Mutex
	asyncOpeners  = map[string]AsyncOpener{}
	memoryOpeners = map[string]MemoryOpener{}
)

// RegisterAsync adds a driver that config can select by name.
// The agent loop does not change.
func RegisterAsync(name string, open AsyncOpener) {
	registryMu.Lock()
	defer registryMu.Unlock()
	asyncOpeners[strings.ToLower(name)] = open
}

// RegisterMemory adds a driver that config can select by name.
// The agent loop does not change.
func RegisterMemory(name string, open MemoryOpener) {
	registryMu.Lock()
	defer registryMu.Unlock()
	memoryOpeners[strings.ToLower(name)] = open
}

func lookupAsync(name string) (AsyncOpener, bool) {
	registryMu.Lock()
	defer registryMu.Unlock()
	open, ok := asyncOpeners[strings.ToLower(name)]
	return open, ok
}

func lookupMemory(name string) (MemoryOpener, bool) {
	registryMu.Lock()
	defer registryMu.Unlock()
	open, ok := memoryOpeners[strings.ToLower(name)]
	return open, ok
}
