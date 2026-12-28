// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"
	"time"

	"github.com/absmach/fluxmq/message"
	qtypes "github.com/absmach/fluxmq/queue/types"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// A service relaying a message on an ordinary topic can mark it with the AMQP
// type property and read the mark back from the queue that captured it. A
// protocol the broker does not know is captured nowhere, and is counted.
func TestLiveCaptureKeepsTypeAndCountsUnknownProtocol(t *testing.T) {
	live := newLiveBrokerWithPolicy(t, trustedTestPolicy())
	ctx := context.Background()
	config := qtypes.DefaultQueueConfig("m", "m/#")
	config.Type = qtypes.QueueTypeStream
	require.NoError(t, live.queues.CreateQueue(ctx, config))

	ch := live.channel(t, "service")
	require.NoError(t, ch.Confirm(false))
	publish := func(protocol, body string) {
		require.True(t, livePublish(t, ch, "", "m/d/c/ch/state/report", amqp091.Publishing{
			Type: "relay-mark", Body: []byte(body),
			Headers: amqp091.Table{message.PropertyProtocol: protocol, message.PropertyExternalID: "node-1"},
		}))
	}
	publish("batch", "lost")
	require.Equal(t, uint64(1), live.queues.GetMetrics().CaptureFailures)
	publish("amqp", "kept")
	require.Eventually(t, func() bool {
		count, err := live.store.Count(ctx, "m")
		return err == nil && count == 1
	}, liveTimeout, 10*time.Millisecond)

	deliveries, err := live.channel(t, "service").Consume("m", "", true, false, false, false,
		amqp091.Table{"x-stream-offset": "first"})
	require.NoError(t, err)
	select {
	case d := <-deliveries:
		require.Equal(t, "kept", string(d.Body))
		require.Equal(t, "relay-mark", d.Type)
		require.Equal(t, "amqp", d.Headers[message.PropertyProtocol])
		require.Equal(t, "node-1", d.Headers[message.PropertyExternalID])
	case <-time.After(liveTimeout):
		t.Fatal("no delivery from the capturing queue")
	}
}
