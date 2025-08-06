package synq_test

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/aredoff/synq"
)

func ExampleQueue() {
	ctx := context.Background()
	q := synq.NewQueue(ctx)

	// Add items to queue
	q.Push("task1")

	// Non-blocking pop
	item := q.Pop()
	fmt.Printf("Popped: %v\n", item)

	// Blocking read
	go func() {
		time.Sleep(100 * time.Millisecond)
		q.Push("delayed task")
	}()

	item, ok := q.Next()
	if ok {
		fmt.Printf("Next: %v\n", item)
	}

	q.Close()
	// Output:
	// Popped: task1
	// Next: delayed task
}

type PrioritizedTask struct {
	Name     string
	Priority int
}

func (t PrioritizedTask) QueuePriority() int {
	return t.Priority
}

func ExampleQueue_priority() {
	ctx := context.Background()
	q := synq.NewQueue(ctx)

	q.Push(
		PrioritizedTask{"low", 10},
		PrioritizedTask{"high", 1},
		PrioritizedTask{"medium", 5},
	)

	for i := 0; i < 3; i++ {
		item := q.Pop()
		if task, ok := item.(PrioritizedTask); ok {
			fmt.Printf("Priority %d: %s\n", task.Priority, task.Name)
		}
	}

	q.Close()
	// Output:
	// Priority 1: high
	// Priority 5: medium
	// Priority 10: low
}

func ExampleMap() {
	m := synq.NewMap[string, int]()

	m.Store("apple", 100)
	m.Store("banana", 200)

	value, ok := m.Load("apple")
	if ok {
		fmt.Printf("apple: %d\n", value)
	}

	// Load or insert
	actual, loaded := m.LoadOrInsert("cherry", 300)
	fmt.Printf("cherry loaded: %t, value: %d\n", loaded, actual)

	fmt.Printf("Length: %d\n", m.Len())
	// Output:
	// apple: 100
	// cherry loaded: false, value: 300
	// Length: 3
}

func ExampleLinkedBuffer() {
	buf := synq.NewLinkedBuffer(1024)

	// Write data
	buf.Write([]byte("Hello "))
	buf.Append([]byte("World!"))

	// Read all data
	reader := buf.NewReader()
	data, _ := io.ReadAll(reader)
	fmt.Printf("Data: %s\n", string(data))

	// Random access read
	p := make([]byte, 5)
	n, _ := buf.ReadAt(p, 6)
	fmt.Printf("At offset 6: %s\n", string(p[:n]))

	fmt.Printf("Length: %d\n", buf.Length())
	// Output:
	// Data: Hello World!
	// At offset 6: World
	// Length: 12
}

func ExampleTTLCache() {
	cache := synq.NewTTLCache[string, string](
		100*time.Millisecond, // TTL
		50*time.Millisecond,  // cleanup interval
	)
	defer cache.Stop()

	cache.Store("key1", "value1")
	cache.Store("key2", "value2")

	// Load immediately
	value, ok := cache.Load("key1")
	if ok {
		fmt.Printf("Found: %s\n", value)
	}

	// Wait for expiration
	time.Sleep(150 * time.Millisecond)

	_, ok = cache.Load("key1")
	fmt.Printf("After expiration: %t\n", ok)

	// Output:
	// Found: value1
	// After expiration: false
}
