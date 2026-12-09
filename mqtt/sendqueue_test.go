// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"sync"
	"testing"
	"time"

	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
)

func item(id uint16) sendItem {
	return sendItem{pkt: &v3.PubAck{FixedHeader: v3.FixedHeader{PacketType: v3.PubAckType}, ID: id}}
}

func idOf(it sendItem) uint16 { return it.pkt.(*v3.PubAck).ID }

func TestSendQueueFIFOAcrossGrowthAndWrap(t *testing.T) {
	q := newSendQueue(100, func() {})
	next, want := uint16(0), uint16(0)
	// Interleave pushes and pops so the ring wraps before and after each growth.
	for round := 1; round <= 40; round++ {
		for range round % 7 * 3 {
			if !q.tryPush(item(next)) {
				break
			}
			next++
		}
		for range round % 5 {
			it, ok := q.tryPop()
			if !ok {
				break
			}
			if got := idOf(it); got != want {
				t.Fatalf("round %d: popped %d, want %d", round, got, want)
			}
			want++
		}
	}
	for it, ok := q.tryPop(); ok; it, ok = q.tryPop() {
		if got := idOf(it); got != want {
			t.Fatalf("drain: popped %d, want %d", got, want)
		}
		want++
	}
	if want != next {
		t.Fatalf("popped %d items, pushed %d", want, next)
	}
}

func TestSendQueueBound(t *testing.T) {
	for _, limit := range []int{1, 3, 8, 9, 1000} {
		q := newSendQueue(limit, func() {})
		for i := range limit {
			if !q.tryPush(item(uint16(i))) {
				t.Fatalf("max %d: push %d refused", limit, i)
			}
		}
		if q.tryPush(item(0)) {
			t.Fatalf("max %d: push past the bound accepted", limit)
		}
		if len(q.buf) != limit {
			t.Fatalf("max %d: storage %d, want exactly the bound", limit, len(q.buf))
		}
		if q.len() != limit {
			t.Fatalf("max %d: len %d", limit, q.len())
		}
	}
}

func TestSendQueueStorage(t *testing.T) {
	q := newSendQueue(1000, func() {})
	if q.buf != nil {
		t.Fatal("an unused queue allocated storage")
	}
	q.tryPush(item(1))
	if len(q.buf) != sendQueueInitial {
		t.Fatalf("first push allocated %d slots, want %d", len(q.buf), sendQueueInitial)
	}
	q.tryPop()
	if len(q.buf) != sendQueueInitial {
		t.Fatal("a small ring was dropped on drain")
	}
	for i := range 1000 {
		q.tryPush(item(uint16(i)))
	}
	q.tryPop()
	if len(q.buf) != 1000 {
		t.Fatalf("burst storage %d", len(q.buf))
	}
	for _, ok := q.tryPop(); ok; _, ok = q.tryPop() {
	}
	if q.buf != nil {
		t.Fatal("a burst's storage was kept after the queue drained")
	}
}

func TestSendQueueSignals(t *testing.T) {
	ready := make(chan struct{}, 1)
	q := newSendQueue(2, func() { signal(ready) })
	q.tryPush(item(1))
	select {
	case <-ready:
	default:
		t.Fatal("push did not wake the sender")
	}
	select {
	case <-q.space: // room remained, so the wakeup was passed on
	default:
		t.Fatal("a push that left room did not pass the wakeup on")
	}
	q.tryPush(item(2)) // fills the queue
	select {
	case <-q.space:
		t.Fatal("a push that filled the queue signalled space")
	default:
	}
	q.tryPop()
	select {
	case <-q.space:
	default:
		t.Fatal("pop did not signal space")
	}
}

// TestSendQueueBlockedProducers runs producers that wait for room the way
// connection.push does, against a slow consumer, and checks nothing is lost,
// reordered per producer, or left waiting.
func TestSendQueueBlockedProducers(t *testing.T) {
	const producers, perProducer = 8, 2000
	ready := make(chan struct{}, 1)
	q := newSendQueue(3, func() { signal(ready) })
	stop := make(chan struct{})

	var wg sync.WaitGroup
	for p := range producers {
		wg.Go(func() {
			for i := range perProducer {
				it := item(uint16(p*perProducer + i))
				for !q.tryPush(it) {
					select {
					case <-q.space:
					case <-stop:
						return
					}
				}
			}
		})
	}

	last := make([]int, producers)
	for i := range last {
		last[i] = -1
	}
	got := 0
	deadline := time.After(30 * time.Second)
	for got < producers*perProducer {
		it, ok := q.tryPop()
		if !ok {
			select {
			case <-ready:
			case <-deadline:
				close(stop)
				t.Fatalf("stalled after %d of %d items", got, producers*perProducer)
			}
			continue
		}
		id := int(idOf(it))
		p, seq := id/perProducer, id%perProducer
		if seq <= last[p] {
			t.Fatalf("producer %d: item %d after %d", p, seq, last[p])
		}
		last[p] = seq
		got++
		if got%97 == 0 {
			time.Sleep(time.Millisecond) // let producers pile up on a full queue
		}
	}
	wg.Wait()
	if q.len() != 0 {
		t.Fatalf("%d items left", q.len())
	}
}
