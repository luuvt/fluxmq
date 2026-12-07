// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import "testing"

func TestDeliveryBacklogSumsChannels(t *testing.T) {
	b := New(nil, nil)
	defer func() {
		// Close would tear down the bare connections below.
		b.connections.Delete("c1")
		b.connections.Delete("c2")
		b.Close()
	}()

	mk := func(unacked, pending int) *Channel {
		ch := &Channel{unacked: map[uint64]*unackedDelivery{}, pending: newPendingQueue(0, 0)}
		for i := range unacked {
			ch.unacked[uint64(i+1)] = &unackedDelivery{}
		}
		for range pending {
			ch.pending.push(pendingDelivery{}, false)
		}
		return ch
	}
	b.connections.Store("c1", &Connection{channels: map[uint16]*Channel{1: mk(3, 2), 2: mk(1, 0)}})
	b.connections.Store("c2", &Connection{channels: map[uint16]*Channel{1: mk(0, 4)}})

	got := b.DeliveryBacklog()
	if got.Unacked != 4 || got.Pending != 6 {
		t.Fatalf("backlog = %+v, want unacked 4 pending 6", got)
	}
}
