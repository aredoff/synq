package synq

import (
	"errors"
	"fmt"
	"io"
	"sync"
)

var (
	ErrNegativeOffset  = errors.New("negative offset")
	ErrPayloadTooLarge = errors.New("payload too large")
)

type slice struct {
	data []byte
	next *slice
}

// LinkedBuffer is a thread-safe buffer that manages data as a linked list of slices.
// It implements io.Writer and provides io.Reader through NewReader().
type LinkedBuffer struct {
	bufferSize int
	head       *slice
	tail       *slice
	length     int
	mu         sync.RWMutex
}

// NewLinkedBuffer creates a new LinkedBuffer with the specified maximum size.
// Optional data slices can be provided to initialize the buffer.
func NewLinkedBuffer(bufferSize int, data ...[]byte) *LinkedBuffer {
	l := &LinkedBuffer{
		bufferSize: bufferSize,
	}

	for _, data := range data {
		l.Append(data)
	}

	return l
}

// Write implements io.Writer. The buffer will not grow beyond maxSize.
// Oldest data is drained if the max size would be exceeded.
func (b *LinkedBuffer) Write(p []byte) (n int, err error) {
	if len(p) == 0 {
		return 0, nil
	}

	if b.bufferSize < len(p) {
		return 0, fmt.Errorf("%w: %d > %d", ErrPayloadTooLarge, len(p), b.bufferSize)
	}

	if b.length+len(p) > b.bufferSize {
		b.Drain(b.length + len(p) - b.bufferSize)
	}

	b.Append(p)

	return len(p), nil
}

// ReadAt reads data starting at the specified offset.
// Implements random access reading similar to io.ReaderAt.
func (b *LinkedBuffer) ReadAt(p []byte, off int64) (n int, err error) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if off < 0 {
		return 0, ErrNegativeOffset
	}
	if off >= int64(b.length) {
		return 0, io.EOF
	}

	remaining := int(off)
	current := b.head
	for remaining >= len(current.data) {
		remaining -= len(current.data)
		current = current.next
	}

	copied := 0
	for copied < len(p) && current != nil {
		toCopy := min(len(p)-copied, len(current.data)-remaining)
		copy(p[copied:], current.data[remaining:remaining+toCopy])
		copied += toCopy
		remaining = 0
		current = current.next
	}

	if copied < len(p) {
		err = io.EOF
	}
	return copied, err
}

// Length returns the total length of all data in the buffer.
func (b *LinkedBuffer) Length() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.length
}

// Slices iterates over all data slices in the buffer.
func (b *LinkedBuffer) Slices(iter func(view []byte)) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for current := b.head; current != nil; current = current.next {
		iter(current.data)
	}
}

// Copy returns a copy of all data in the buffer as a single slice.
func (b *LinkedBuffer) Copy() []byte {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.length == 0 {
		return nil
	}

	result := make([]byte, b.length)
	offset := 0
	for current := b.head; current != nil; current = current.next {
		copy(result[offset:], current.data)
		offset += len(current.data)
	}
	return result
}

// Append adds data to the end of the buffer.
func (b *LinkedBuffer) Append(data []byte) {
	if len(data) == 0 {
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	newSlice := &slice{data: data}

	if b.tail == nil {
		b.head = newSlice
		b.tail = newSlice
	} else {
		b.tail.next = newSlice
		b.tail = newSlice
	}

	b.length += len(data)
}

// Prepend adds data to the beginning of the buffer.
func (b *LinkedBuffer) Prepend(data []byte) {
	if len(data) == 0 {
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	newSlice := &slice{data: data}

	newSlice.next = b.head
	b.head = newSlice
	if b.tail == nil {
		b.tail = newSlice
	}

	b.length += len(data)
}

// Drain removes the specified number of bytes from the beginning of the buffer.
func (b *LinkedBuffer) Drain(length int) {
	if length <= 0 {
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	for length > 0 && b.head != nil {
		if length >= len(b.head.data) {
			length -= len(b.head.data)
			b.length -= len(b.head.data)
			b.head = b.head.next
			if b.head == nil {
				b.tail = nil
			}
		} else {
			b.head.data = b.head.data[length:]
			b.length -= length
			length = 0
		}
	}
}

// Replace replaces all buffer contents with the provided data.
func (b *LinkedBuffer) Replace(data []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()

	newSlice := &slice{data: data}

	b.head = newSlice
	b.tail = newSlice
	b.length = len(data)
}

// NewReader creates a new io.Reader for sequential reading from the buffer.
func (b *LinkedBuffer) NewReader() io.Reader {
	return &bufferReader{buffer: b}
}

type bufferReader struct {
	buffer *LinkedBuffer
	offset int64
}

func (r *bufferReader) Read(p []byte) (n int, err error) {
	n, err = r.buffer.ReadAt(p, r.offset)
	r.offset += int64(n)
	return
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
