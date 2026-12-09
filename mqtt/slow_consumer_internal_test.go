// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"net"
	"testing"
	"time"
)

func TestSlowConsumerStreak(t *testing.T) {
	c := &connection{data: newSendQueue(4, make(chan struct{}, 1)), slowTimeout: time.Hour}

	fill := func(n int) {
		for _, ok := c.data.tryPop(); ok; _, ok = c.data.tryPop() {
		}
		for range n {
			c.data.tryPush(sendItem{})
		}
	}

	fill(4)
	if c.noteFull() {
		t.Fatal("first refusal must not close")
	}
	start := c.fullSince.Load()
	if start == 0 {
		t.Fatal("streak not started")
	}

	// A reader freeing one slot at a time keeps the streak.
	fill(4)
	c.noteAccepted()
	if c.fullSince.Load() != start {
		t.Fatal("accept on a near-full queue reset the streak")
	}

	// Draining to half ends it.
	fill(2)
	c.noteAccepted()
	if c.fullSince.Load() != 0 {
		t.Fatal("accept on a half-empty queue kept the streak")
	}

	// A full queue that the send loop keeps turning over is not slow.
	fill(4)
	c.noteFull()
	c.fullSince.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	c.dequeued.Add(uint64(c.data.max))
	if c.noteFull() {
		t.Fatal("closed a reader that drained a full queue's worth")
	}
	if age := time.Since(time.Unix(0, c.fullSince.Load())); age > time.Minute {
		t.Fatal("progress did not restart the window")
	}

	// Past the timeout with no progress, the refusal closes, once.
	c.closeCh = make(chan struct{})
	c.socketClosed = make(chan struct{})
	c.conn = nopConn{}
	c.fullSince.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	if !c.noteFull() {
		t.Fatal("streak past timeout did not close")
	}
	if c.noteFull() {
		t.Fatal("second refusal reported closing again")
	}
	if !c.SlowConsumer() || !c.closed.Load() {
		t.Fatal("connection not marked slow and closed")
	}
}

// nopConn is a net.Conn that accepts Close and nothing else.
type nopConn struct{ net.Conn }

func (nopConn) Close() error { return nil }
