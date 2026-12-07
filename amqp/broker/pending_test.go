// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"bytes"
	"context"
	"strconv"
	"sync/atomic"
	"testing"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/message"
)

func pd(topic string, n int) pendingDelivery {
	return pendingDelivery{topic: topic, payload: make([]byte, n)}
}

func TestPendingQueueCaps(t *testing.T) {
	q := newPendingQueue(2, 100)
	if !q.push(pd("a", 10), true) || !q.push(pd("b", 10), true) {
		t.Fatal("pushes under the caps must succeed")
	}
	if q.push(pd("c", 10), true) {
		t.Fatal("item cap must refuse a capped push")
	}
	if !q.push(pd("d", 10), false) {
		t.Fatal("an uncapped push must always succeed")
	}
	if q.len() != 3 {
		t.Fatalf("len = %d, want 3", q.len())
	}

	q = newPendingQueue(10, 50)
	if !q.push(pd("a", 200), true) {
		t.Fatal("an empty queue must accept one oversized item")
	}
	if q.push(pd("b", 1), true) {
		t.Fatal("byte cap must refuse once exceeded")
	}
}

func TestPendingQueueOrderAndAccounting(t *testing.T) {
	q := newPendingQueue(1000, 1<<20)
	for i := range 200 {
		q.push(pd(strconv.Itoa(i), 7), true)
	}
	for i := range 150 {
		got, ok := q.pop()
		if !ok || got.topic != strconv.Itoa(i) {
			t.Fatalf("pop %d = %q, %v", i, got.topic, ok)
		}
	}
	// Returning the last popped item keeps FIFO order across compaction.
	last := pd("149", 7)
	q.pushFront(last)
	for i := 149; i < 200; i++ {
		got, ok := q.pop()
		if !ok || got.topic != strconv.Itoa(i) {
			t.Fatalf("pop %d = %q, %v", i, got.topic, ok)
		}
	}
	if q.len() != 0 || q.bytes != 0 {
		t.Fatalf("drained queue: len %d bytes %d", q.len(), q.bytes)
	}
	q.pushFront(pd("x", 3))
	if got, _ := q.pop(); got.topic != "x" || q.bytes != 0 {
		t.Fatalf("pushFront on empty queue: %q bytes %d", got.topic, q.bytes)
	}
}

// newFullWindowConn returns a channel whose single manual-ack consumer has a full
// prefetch window, so every delivery is held back in the pending queue.
func newFullWindowConn(t *testing.T, autoCommit bool) (*Broker, *Channel) {
	t.Helper()
	b, _, ch := newDeliveryConn(t, &bytes.Buffer{}, testTelemetryWild)
	cons := ch.consumers[testCtag]
	cons.noAck = false
	cons.autoCommitStream = new(atomic.Bool)
	cons.autoCommitStream.Store(autoCommit)
	ch.prefetchCount = 1
	ch.unacked[1] = &unackedDelivery{deliveryTag: 1}
	ch.pending = newPendingQueue(2, 1<<20)
	return b, ch
}

func queueEnvelope(stream bool, offset uint64) *message.Envelope {
	env := message.New(testTelemetryRoom1, []byte("x"))
	env.BrokerMeta.Queue = message.QueueMetadata{Name: "q", GroupID: "g", Offset: offset}
	if stream {
		env.BrokerMeta.Queue.Stream = message.Some(message.StreamMetadata{Offset: offset})
	}
	return env
}

func TestDeliverReportsBusyWhenCappedPendingFull(t *testing.T) {
	cases := map[string]struct {
		autoCommit bool
		env        func(i uint64) *message.Envelope
	}{
		"pub/sub":            {env: func(uint64) *message.Envelope { return message.New(testTelemetryRoom1, []byte("x")) }},
		"auto-commit stream": {autoCommit: true, env: func(i uint64) *message.Envelope { return queueEnvelope(true, i) }},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			b, ch := newFullWindowConn(t, tc.autoCommit)
			for i := range uint64(2) {
				if err := b.DeliverToClient(context.Background(), PrefixedClientID(testConn1), tc.env(i)); err != nil {
					t.Fatalf("delivery %d under the cap: %v", i, err)
				}
			}
			err := b.DeliverToClient(context.Background(), PrefixedClientID(testConn1), tc.env(2))
			if !corebroker.IsErrConsumerBusy(err) || corebroker.IsErrClientNotConnected(err) {
				t.Fatalf("want ErrConsumerBusy only, got %v", err)
			}
			if ch.pending.len() != 2 {
				t.Fatalf("pending = %d, want 2", ch.pending.len())
			}
		})
	}
}

// Queue deliveries tracked in the group's pending list are never refused here.
func TestDeliverQueueModeIgnoresPendingCap(t *testing.T) {
	b, ch := newFullWindowConn(t, false)
	for i := range uint64(5) {
		if err := b.DeliverToClient(context.Background(), PrefixedClientID(testConn1), queueEnvelope(false, i)); err != nil {
			t.Fatalf("queue delivery %d: %v", i, err)
		}
	}
	if ch.pending.len() != 5 {
		t.Fatalf("pending = %d, want 5", ch.pending.len())
	}
}
