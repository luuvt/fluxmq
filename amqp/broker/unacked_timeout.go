// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"
	"time"

	"github.com/absmach/fluxmq/amqp/codec"
)

// unackedCheckInterval is how often a connection looks for overdue deliveries.
func unackedCheckInterval(timeout time.Duration) time.Duration {
	return min(max(timeout/4, 10*time.Millisecond), 30*time.Second)
}

// unackedTimeoutMonitor closes channels holding a delivery unacked longer than timeout (RabbitMQ consumer_timeout).
func (c *Connection) unackedTimeoutMonitor(timeout time.Duration) {
	ticker := time.NewTicker(unackedCheckInterval(timeout))
	defer ticker.Stop()

	for {
		select {
		case <-c.closeCh:
			return
		case now := <-ticker.C:
			c.channelsMu.RLock()
			channels := make([]*Channel, 0, len(c.channels))
			for _, ch := range c.channels {
				channels = append(channels, ch)
			}
			c.channelsMu.RUnlock()

			for _, ch := range channels {
				if ud, age := ch.oldestUnsettled(now); ud != nil && age > timeout {
					ch.closeForUnackedTimeout(ud, age, timeout)
				}
			}
		}
	}
}

// oldestUnsettled returns the oldest delivery whose ack settles a queue record.
func (ch *Channel) oldestUnsettled(now time.Time) (*unackedDelivery, time.Duration) {
	ch.unackedMu.Lock()
	defer ch.unackedMu.Unlock()

	var oldest *unackedDelivery
	for _, ud := range ch.unacked {
		if ud.settles() && (oldest == nil || ud.deliveredAt < oldest.deliveredAt) {
			oldest = ud
		}
	}
	if oldest == nil {
		return nil, 0
	}
	snapshot := *oldest
	return &snapshot, now.Sub(time.Unix(0, oldest.deliveredAt))
}

// closeForUnackedTimeout only marks and writes the close: it runs off the read loop, which then ignores ch until close-ok.
func (ch *Channel) closeForUnackedTimeout(ud *unackedDelivery, age, timeout time.Duration) {
	if ch.closed.Load() || !ch.serverClosing.CompareAndSwap(false, true) {
		return
	}
	c := ch.conn
	c.broker.stats.IncrementUnackedTimeouts()
	c.logger.Warn("amqp channel closed: delivery not acknowledged in time",
		"remote", c.connID,
		"channel", ch.id,
		"queue", ud.queueName,
		"group", ud.groupID,
		"delivery_tag", ud.deliveryTag,
		"age", age.Round(time.Millisecond),
		"timeout", timeout)

	text := fmt.Sprintf("PRECONDITION_FAILED - delivery acknowledgement on channel %d timed out. Timeout value used: %d ms",
		ch.id, timeout.Milliseconds())
	if err := c.sendChannelClose(ch.id, codec.PreconditionFailed, text, 0, 0); err != nil {
		c.logger.Debug("unacked timeout channel close failed", "channel", ch.id, "error", err)
	}
}
