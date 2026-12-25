// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package messages

import (
	"sync"
	"sync/atomic"

	"github.com/absmach/fluxmq/message"
)

// Queue defines operations on offline message queue.
type Queue interface {
	// Enqueue borrows msg and stores an independent envelope clone.
	Enqueue(msg *message.Envelope) error
	// Dequeue transfers ownership of the returned envelope to the caller.
	Dequeue() *message.Envelope
	Len() int
	IsEmpty() bool
	IsFull() bool
	// Peek returns a borrowed envelope owned by the queue.
	Peek() *message.Envelope
	// Drain transfers ownership of every returned envelope to the caller.
	Drain() []*message.Envelope
	// Snapshot returns a clone of every queued envelope, in order, and leaves
	// the queue as it is. The caller owns the clones.
	Snapshot() []*message.Envelope
}

// queue is a queue for offline messages (QoS > 0).
type queue struct {
	mu          sync.Mutex
	messages    []*message.Envelope
	maxSize     int
	maxBytes    int64 // 0 = no byte cap
	bytes       int64
	evictOnFull bool
}

// queuedSize is the bytes a queued message is charged for.
func queuedSize(msg *message.Envelope) int64 {
	return int64(len(msg.Topic) + len(msg.PayloadBytes()))
}

// NewMessageQueue creates a new message queue.
// If evictOnFull is true, the oldest message is evicted when the queue is full.
// If false, Enqueue returns ErrQueueFull.
func NewMessageQueue(maxSize int, evictOnFull bool) *queue {
	return NewMessageQueueWithBytes(maxSize, 0, evictOnFull)
}

// NewMessageQueueWithBytes also caps the queued topic+payload bytes; maxBytes 0 means no byte cap.
// An empty queue always takes one message, so a message larger than the cap is still delivered.
func NewMessageQueueWithBytes(maxSize int, maxBytes int64, evictOnFull bool) *queue {
	if maxSize <= 0 {
		maxSize = 1000
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	return &queue{
		messages:    make([]*message.Envelope, 0),
		maxSize:     maxSize,
		maxBytes:    maxBytes,
		evictOnFull: evictOnFull,
	}
}

// fullFor reports whether adding size bytes would break a cap.
func (q *queue) fullFor(size int64) bool {
	if len(q.messages) == 0 {
		return false
	}
	return len(q.messages) >= q.maxSize || (q.maxBytes > 0 && q.bytes+size > q.maxBytes)
}

// popLocked removes the oldest message and releases its byte charge.
func (q *queue) popLocked() *message.Envelope {
	msg := q.messages[0]
	q.messages[0] = nil
	q.messages = q.messages[1:]
	q.bytes -= queuedSize(msg)
	return msg
}

// Offline queue overflow, process-wide: these queues back MQTT sessions only.
var offlineEvicted, offlineRejected atomic.Uint64

// OfflineOverflow returns messages evicted from and refused by full offline queues.
func OfflineOverflow() (evicted, rejected uint64) {
	return offlineEvicted.Load(), offlineRejected.Load()
}

// Enqueue adds a message to the queue.
// If the queue is at capacity, the oldest messages are evicted (or ErrQueueFull with the reject policy).
func (q *queue) Enqueue(msg *message.Envelope) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	size := queuedSize(msg)
	if q.fullFor(size) && !q.evictOnFull {
		offlineRejected.Add(1)
		return ErrQueueFull
	}
	for q.fullFor(size) {
		offlineEvicted.Add(1)
		message.Release(q.popLocked())
	}

	cp := msg.Clone()
	q.messages = append(q.messages, cp)
	q.bytes += queuedSize(cp) // charge what popLocked will refund
	return nil
}

// Dequeue removes and returns the first message from the queue.
// Returns nil if the queue is empty.
func (q *queue) Dequeue() *message.Envelope {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.messages) == 0 {
		return nil
	}

	return q.popLocked()
}

// Bytes returns the topic+payload bytes held by the queue.
func (q *queue) Bytes() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}

// Peek returns the first message without removing it.
func (q *queue) Peek() *message.Envelope {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.messages) == 0 {
		return nil
	}
	return q.messages[0]
}

// Len returns the number of messages in the queue.
func (q *queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.messages)
}

// IsEmpty returns true if the queue is empty.
func (q *queue) IsEmpty() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.messages) == 0
}

// IsFull returns true if the queue is at capacity.
func (q *queue) IsFull() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.messages) >= q.maxSize || (q.maxBytes > 0 && q.bytes >= q.maxBytes)
}

// Drain removes and returns all messages from the queue.
func (q *queue) Drain() []*message.Envelope {
	q.mu.Lock()
	defer q.mu.Unlock()

	msgs := q.messages
	q.messages = make([]*message.Envelope, 0)
	q.bytes = 0
	return msgs
}

// Snapshot returns clones of all messages without removing them.
func (q *queue) Snapshot() []*message.Envelope {
	q.mu.Lock()
	defer q.mu.Unlock()

	msgs := make([]*message.Envelope, len(q.messages))
	for i, msg := range q.messages {
		msgs[i] = msg.Clone()
	}
	return msgs
}
