// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

// Per-channel caps on deliveries held back by prefetch or channel.flow.
const (
	maxPendingDeliveries = 1024
	maxPendingBytes      = 16 << 20
)

type pendingDelivery struct {
	consumerTag string
	queue       string
	topic       string
	payload     []byte
	props       map[string]string
}

// size approximates the memory a pending delivery holds.
func (pd *pendingDelivery) size() int {
	n := len(pd.topic) + len(pd.payload)
	for k, v := range pd.props {
		n += len(k) + len(v)
	}
	return n
}

// pendingQueue is a bounded FIFO of held-back deliveries. Not safe for concurrent use.
type pendingQueue struct {
	items    []pendingDelivery
	head     int
	bytes    int
	maxItems int
	maxBytes int
}

func newPendingQueue(maxItems, maxBytes int) pendingQueue {
	return pendingQueue{maxItems: maxItems, maxBytes: maxBytes}
}

func (q *pendingQueue) len() int { return len(q.items) - q.head }

// push appends pd unless capped and the queue is full; an empty queue always accepts one item.
// Uncapped items are bounded elsewhere (queue PEL) and only count toward the totals.
func (q *pendingQueue) push(pd pendingDelivery, capped bool) bool {
	n := pd.size()
	if capped && q.len() > 0 && (q.len() >= q.maxItems || q.bytes+n > q.maxBytes) {
		return false
	}
	q.items = append(q.items, pd)
	q.bytes += n
	return true
}

// pushFront returns a popped item to the head; it bypasses the caps it was admitted under.
func (q *pendingQueue) pushFront(pd pendingDelivery) {
	q.bytes += pd.size()
	if q.head > 0 {
		q.head--
		q.items[q.head] = pd
		return
	}
	q.items = append(q.items, pendingDelivery{})
	copy(q.items[1:], q.items)
	q.items[0] = pd
}

func (q *pendingQueue) pop() (pendingDelivery, bool) {
	if q.len() == 0 {
		return pendingDelivery{}, false
	}
	pd := q.items[q.head]
	q.items[q.head] = pendingDelivery{}
	q.head++
	q.bytes -= pd.size()
	switch {
	case q.head == len(q.items):
		q.items = q.items[:0]
		q.head = 0
	case q.head >= 64 && q.head*2 >= len(q.items):
		n := copy(q.items, q.items[q.head:])
		clear(q.items[n:])
		q.items = q.items[:n]
		q.head = 0
	}
	return pd, true
}
