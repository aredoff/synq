// Package synq provides primitives for asynchronous and concurrent programming in Go.
//
// The package includes the following primitives:
//
//   - Queue: A thread-safe priority queue with graceful shutdown capabilities
//   - Map: A generic thread-safe concurrent map
//   - LinkedBuffer: A linked-list based buffer with io.Writer/Reader support
//   - TTLCache: A generic cache with automatic expiration
//
// All primitives are designed to be safe for concurrent use and follow Go idioms.
package synq
