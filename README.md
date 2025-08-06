# synq

Go package providing primitives for asynchronous and concurrent programming.

## Installation

```bash
go get github.com/aredoff/synq
```

## Primitives

### Queue

Thread-safe priority queue with graceful shutdown support.

**Key Features:**
- Priority queue via `Prioritized` interface
- Blocking read operations with `Next()`
- Graceful shutdown with `Drain()` and `Close()`
- Context-aware operations

```go
ctx := context.Background()
q := synq.NewQueue(ctx)

// Add items
q.Push("item1", "item2")

// Blocking read
item, ok := q.Next()
if ok {
    fmt.Println("Received:", item)
}

// Graceful shutdown
q.Drain(5 * time.Second)
q.Close()
```

### Map

Generic thread-safe map with RWMutex for concurrent access.

**Key Features:**
- Generic types for keys and values
- Iteration with snapshot approach
- Atomic Load/Store/Delete operations
- Data copying capabilities

```go
m := synq.NewMap[string, int]()

// Data operations
m.Store("key1", 42)
value, ok := m.Load("key1")

// Iteration
m.Iter(func(key string, value int) bool {
    fmt.Printf("%s: %d\n", key, value)
    return true // continue
})
```

### LinkedBuffer

Linked list buffer with io.Writer/io.Reader interface support.

**Key Features:**
- Automatic size management with drain strategy
- Random access via `ReadAt()`
- Stream operations via `Write()`/`NewReader()`
- Thread-safe operations

```go
buf := synq.NewLinkedBuffer(1024)

// Write data
buf.Write([]byte("hello"))
buf.Append([]byte(" world"))

// Read data
reader := buf.NewReader()
data, _ := io.ReadAll(reader)
fmt.Println(string(data)) // "hello world"
```

### TTLCache

Generic cache with automatic expiration of entries.

**Key Features:**
- Configurable entry lifetime
- Automatic cleanup of expired entries
- Generic types
- Background cleanup goroutine

```go
cache := synq.NewTTLCache[string, string](
    5*time.Minute,  // TTL
    1*time.Minute,  // cleanup interval
)

cache.Store("key", "value")
value, ok := cache.Load("key")

// Extend lifetime
cache.Renew("key")

// Stop background process
cache.Stop()
```

## Interfaces

### Prioritized

Interface for items that can be prioritized in Queue:

```go
type Prioritized interface {
    QueuePriority() int
}
```

Items with lower priority values are processed first.

## Errors

The package defines the following errors:

- `ErrQueueClosed` - operation on closed queue
- `ErrQueueDraining` - attempt to add during drain
- `ErrNegativeOffset` - negative offset when reading buffer
- `ErrPayloadTooLarge` - buffer size exceeded

## License

MIT License. See [LICENSE](LICENSE) file.