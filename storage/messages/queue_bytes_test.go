// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package messages

import (
	"errors"
	"testing"

	"github.com/absmach/fluxmq/message"
)

func sized(topic string, n int) *message.Envelope {
	return message.New(topic, make([]byte, n))
}

// The byte cap evicts the oldest messages until the new one fits.
func TestQueueByteCapEvicts(t *testing.T) {
	q := NewMessageQueueWithBytes(100, 300, true)
	for _, tp := range []string{"a", "b", "c"} {
		if err := q.Enqueue(sized(tp, 99)); err != nil {
			t.Fatal(err)
		}
	}
	if q.Bytes() != 300 || !q.IsFull() {
		t.Fatalf("bytes = %d full = %v", q.Bytes(), q.IsFull())
	}
	if err := q.Enqueue(sized("d", 149)); err != nil {
		t.Fatal(err)
	}
	if got := q.Peek().Topic; got != "c" || q.Len() != 2 || q.Bytes() != 250 {
		t.Fatalf("head %q len %d bytes %d", got, q.Len(), q.Bytes())
	}
	if m := q.Dequeue(); m.Topic != "c" || q.Bytes() != 150 {
		t.Fatalf("dequeue %q bytes %d", m.Topic, q.Bytes())
	}
	if msgs := q.Drain(); len(msgs) != 1 || q.Bytes() != 0 {
		t.Fatalf("drain %d bytes %d", len(msgs), q.Bytes())
	}
}

// The reject policy refuses what does not fit, and an empty queue takes one oversized message.
func TestQueueByteCapRejectAndOversized(t *testing.T) {
	q := NewMessageQueueWithBytes(100, 100, false)
	if err := q.Enqueue(sized("big", 500)); err != nil {
		t.Fatalf("empty queue refused an oversized message: %v", err)
	}
	if err := q.Enqueue(sized("x", 1)); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("want ErrQueueFull, got %v", err)
	}
	if q.Len() != 1 || q.Bytes() != 503 {
		t.Fatalf("len %d bytes %d", q.Len(), q.Bytes())
	}
}

// Without a byte cap only the message count limits the queue.
func TestQueueNoByteCap(t *testing.T) {
	q := NewMessageQueue(10, true)
	for range 5 {
		if err := q.Enqueue(sized("t", 1<<20)); err != nil {
			t.Fatal(err)
		}
	}
	if q.Len() != 5 || q.IsFull() {
		t.Fatalf("len %d full %v", q.Len(), q.IsFull())
	}
}
