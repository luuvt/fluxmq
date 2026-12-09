// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

// DeliveryBacklog totals what all channels hold for their consumers.
type DeliveryBacklog struct {
	Unacked      int // delivered, awaiting basic.ack
	Pending      int // waiting for prefetch room or channel.flow
	PendingBytes int
}

// DeliveryBacklog walks every channel once. Each channel's locks are held only
// while its counts are read, so a scrape never stalls delivery for long.
func (b *Broker) DeliveryBacklog() DeliveryBacklog {
	var total DeliveryBacklog
	b.connections.Range(func(_, value any) bool {
		conn, ok := value.(*Connection)
		if !ok {
			return true
		}
		conn.channelsMu.RLock()
		chans := make([]*Channel, 0, len(conn.channels))
		for _, ch := range conn.channels {
			chans = append(chans, ch)
		}
		conn.channelsMu.RUnlock()
		for _, ch := range chans {
			ch.unackedMu.Lock()
			total.Unacked += len(ch.unacked)
			ch.unackedMu.Unlock()
			ch.pendingMu.Lock()
			total.Pending += ch.pending.len()
			total.PendingBytes += ch.pending.bytes
			ch.pendingMu.Unlock()
		}
		return true
	})
	return total
}
