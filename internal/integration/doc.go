// Package integration holds tests that combine drivers from several Lorn modules,
// such as Kafka with a Postgres run store. It is its own module so the drivers'
// modules never depend on each other just for tests. It has no library code.
package integration
