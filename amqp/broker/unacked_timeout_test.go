// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/absmach/fluxmq/amqp/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const unackedTestTimeout = 100 * time.Millisecond

// startUnackedMonitor runs the monitor on ch's connection and returns a func that stops it.
func startUnackedMonitor(t *testing.T, ch *Channel) func() {
	t.Helper()
	c := ch.conn
	c.closeCh = make(chan struct{})
	c.channels[ch.id] = ch
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.unackedTimeoutMonitor(unackedTestTimeout)
	}()
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			close(c.closeCh)
			<-done
		}
	}
	t.Cleanup(stop)
	return stop
}

func addUnacked(ch *Channel, tag uint64, settles bool, age time.Duration) {
	ch.unackedMu.Lock()
	ch.unacked[tag] = &unackedDelivery{
		deliveryTag: tag,
		queueName:   "q",
		groupID:     "g",
		queued:      settles,
		deliveredAt: time.Now().Add(-age).UnixNano(),
	}
	ch.unackedMu.Unlock()
}

func TestUnackedTimeoutClosesChannel(t *testing.T) {
	ch, buf := newTestChannel(t)
	addUnacked(ch, 1, true, 0)
	stop := startUnackedMonitor(t, ch)

	require.Eventually(t, ch.serverClosing.Load, 2*time.Second, 5*time.Millisecond,
		"an overdue queue delivery must close the channel")
	time.Sleep(3 * unackedCheckInterval(unackedTestTimeout)) // later ticks must not close it again
	stop()

	frames := readFramesFrom(t, buf, 0)
	require.Len(t, frames, 1, "the channel is closed once")
	decoded, err := frames[0].Decode()
	require.NoError(t, err)
	closeMethod, ok := decoded.(*codec.ChannelClose)
	require.True(t, ok, "expected channel.close, got %T", decoded)
	assert.EqualValues(t, codec.PreconditionFailed, closeMethod.ReplyCode)
	assert.Contains(t, closeMethod.ReplyText, "delivery acknowledgement on channel 1 timed out")
	assert.EqualValues(t, 1, ch.conn.broker.stats.GetUnackedTimeouts())
}

func TestUnackedTimeoutIgnoresSettleFreeAndRecentDeliveries(t *testing.T) {
	ch, buf := newTestChannel(t)
	addUnacked(ch, 1, false, time.Hour) // pub/sub or auto-commit: its ack settles nothing
	addUnacked(ch, 2, true, -time.Hour) // fresh for the whole test
	stop := startUnackedMonitor(t, ch)

	time.Sleep(5 * unackedCheckInterval(unackedTestTimeout))
	stop()

	assert.False(t, ch.serverClosing.Load())
	assert.Zero(t, buf.Len(), "nothing may be written")
	assert.Zero(t, ch.conn.broker.stats.GetUnackedTimeouts())
}

func TestUnackedTimeoutSkipsChannelAlreadyClosing(t *testing.T) {
	ch, buf := newTestChannel(t)
	addUnacked(ch, 1, true, time.Hour)
	ch.serverClosing.Store(true)
	stop := startUnackedMonitor(t, ch)

	time.Sleep(3 * unackedCheckInterval(unackedTestTimeout))
	stop()

	assert.Zero(t, buf.Len(), "a channel already being closed gets no second close")
	assert.Zero(t, ch.conn.broker.stats.GetUnackedTimeouts())
}

func TestUnackedCheckInterval(t *testing.T) {
	assert.Equal(t, 10*time.Millisecond, unackedCheckInterval(time.Millisecond))
	assert.Equal(t, 15*time.Second, unackedCheckInterval(time.Minute))
	assert.Equal(t, 30*time.Second, unackedCheckInterval(30*time.Minute))
}

// ageAll backdates every recorded delivery so the next check finds them overdue.
func ageAll(ch *Channel) {
	ch.unackedMu.Lock()
	for _, ud := range ch.unacked {
		ud.deliveredAt = time.Now().Add(-time.Hour).UnixNano()
	}
	ch.unackedMu.Unlock()
}

func TestUnackedTimeoutThroughSendDelivery(t *testing.T) {
	t.Run("manual queue consumer is held to the timeout", func(t *testing.T) {
		ch, _ := newTestChannel(t)
		cons := &consumer{tag: "c1", queueName: testEvents, autoCommitStream: new(atomic.Bool)}
		require.NoError(t, ch.sendDelivery(cons, "client/update", []byte("x"), streamProps(1)))
		ageAll(ch)
		ud, _ := ch.oldestUnsettled(time.Now())
		require.NotNil(t, ud, "a queue delivery waits for its ack")
	})

	t.Run("auto-commit turned on after delivery is not", func(t *testing.T) {
		ch, _ := newTestChannel(t)
		cons := &consumer{tag: "c1", queueName: testEvents, autoCommitStream: new(atomic.Bool)}
		require.NoError(t, ch.sendDelivery(cons, "client/update", []byte("x"), streamProps(1)))
		cons.autoCommitStream.Store(true) // subscribe learns the group mode after deliveries began
		ageAll(ch)
		ud, _ := ch.oldestUnsettled(time.Now())
		assert.Nil(t, ud, "an auto-commit delivery settles nothing")
	})

	t.Run("pub/sub delivery is not", func(t *testing.T) {
		ch, _ := newTestChannel(t)
		cons := &consumer{tag: "c1", mqttFilter: "a/#"}
		require.NoError(t, ch.sendDelivery(cons, "a/b", []byte("x"), nil))
		ageAll(ch)
		ud, _ := ch.oldestUnsettled(time.Now())
		assert.Nil(t, ud)
	})
}
