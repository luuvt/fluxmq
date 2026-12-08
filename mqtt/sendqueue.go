// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package mqtt

import "sync"

const (
	sendQueueInitial = 8  // slots allocated on first use
	sendQueueKeep    = 64 // an emptied ring at most this large is kept
)

// sendQueue is a bounded FIFO of packets for one connection. Its storage
// grows with use up to max and is dropped once it drains, so an idle
// connection holds a few slots instead of a full queue's worth.
//
// Producers wait on space and the send loop waits on the connection's ready
// channel; both carry at most one pending signal.
type sendQueue struct {
	mu    sync.Mutex
	buf   []sendItem // ring; len(buf) is the current storage
	head  int
	n     int
	max   int
	ready chan struct{} // shared with the other queue of the connection
	space chan struct{}
}

func newSendQueue(max int, ready chan struct{}) *sendQueue {
	return &sendQueue{max: max, ready: ready, space: make(chan struct{}, 1)}
}

// tryPush appends item unless the queue holds max items.
func (q *sendQueue) tryPush(item sendItem) bool {
	q.mu.Lock()
	if q.n == q.max {
		q.mu.Unlock()
		return false
	}
	if q.n == len(q.buf) {
		q.grow()
	}
	q.buf[(q.head+q.n)%len(q.buf)] = item
	q.n++
	room := q.n < q.max
	q.mu.Unlock()

	signal(q.ready)
	if room {
		signal(q.space) // pass the wakeup on to another waiting producer
	}
	return true
}

// tryPop removes the oldest item.
func (q *sendQueue) tryPop() (sendItem, bool) {
	q.mu.Lock()
	if q.n == 0 {
		q.mu.Unlock()
		return sendItem{}, false
	}
	item := q.buf[q.head]
	q.buf[q.head] = sendItem{}
	q.head = (q.head + 1) % len(q.buf)
	q.n--
	if q.n == 0 {
		q.head = 0
		if len(q.buf) > sendQueueKeep {
			q.buf = nil // let a burst's storage go
		}
	}
	q.mu.Unlock()

	signal(q.space)
	return item, true
}

// len reports the queued item count.
func (q *sendQueue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.n
}

// grow doubles the ring, capped at max. Caller holds mu and n == len(buf).
func (q *sendQueue) grow() {
	size := min(max(2*len(q.buf), sendQueueInitial), q.max)
	buf := make([]sendItem, size)
	for i := range q.n {
		buf[i] = q.buf[(q.head+i)%len(q.buf)]
	}
	q.buf, q.head = buf, 0
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
