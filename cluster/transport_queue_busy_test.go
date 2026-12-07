// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"
	corebroker "github.com/absmach/fluxmq/broker"
	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testFull is the error text a full consumer reports.
const testFull = "full"

func busyDelivery(client, queue, group string, offset uint64) QueueDelivery {
	d := newQueueDelivery(client, queue, "m", "x")
	d.Message.BrokerMeta.Queue.GroupID = group
	d.Message.BrokerMeta.Queue.Offset = offset
	return d
}

// A full consumer is alive: no retry, no eviction signal, and the circuit stays closed.
func TestSendRouteQueueMessageBusyKeepsCircuitClosed(t *testing.T) {
	calls := 0
	answer := &clusterv1.RouteQueueMessageResponse{Success: false, Error: testFull, ConsumerBusy: true}
	mock := &mockBrokerClient{
		routeQueueMessageFn: func(context.Context, *connect.Request[clusterv1.RouteQueueMessageRequest]) (*connect.Response[clusterv1.RouteQueueMessageResponse], error) {
			calls++
			return connect.NewResponse(answer), nil
		},
	}
	tr := newTestTransport(testNodeA, mock)
	d := busyDelivery(testWorkerA, testOrders, "g", 1)

	for range failureThreshold * 2 {
		err := tr.SendRouteQueueMessage(context.Background(), testNodeA, testWorkerA, d.Message)
		require.Error(t, err)
		assert.True(t, corebroker.IsErrConsumerBusy(err), "got %v", err)
		assert.False(t, corebroker.IsErrClientNotConnected(err), "busy must not evict")
	}
	assert.Equal(t, failureThreshold*2, calls, "one attempt per send")

	answer = &clusterv1.RouteQueueMessageResponse{Success: true}
	require.NoError(t, tr.SendRouteQueueMessage(context.Background(), testNodeA, testWorkerA, d.Message))
}

// A busy batch stops after one round and names exactly the refused deliveries.
func TestSendRouteQueueBatchBusyNamesRefused(t *testing.T) {
	calls := 0
	mock := &mockBrokerClient{
		routeQueueBatchFn: func(context.Context, *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error) {
			calls++
			return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
				Success:   false,
				Delivered: 1,
				Failures: []*clusterv1.RouteQueueBatchError{
					{Index: 1, ClientId: testWorkerA, Error: testFull, ConsumerBusy: true},
					{Index: 2, ClientId: testWorkerA, Error: testFull, ConsumerBusy: true},
				},
			}), nil
		},
	}
	tr := newTestTransport(testNodeA, mock)
	ds := []QueueDelivery{
		busyDelivery(testWorkerA, testOrders, "g", 10),
		busyDelivery(testWorkerA, testOrders, "g", 11),
		busyDelivery(testWorkerA, testOrders, "g", 12),
	}

	err := tr.SendRouteQueueBatch(context.Background(), testNodeA, ds)
	require.Error(t, err)
	assert.Equal(t, 1, calls, "no partial retry against a full consumer")
	assert.True(t, corebroker.IsErrConsumerBusy(err))
	assert.False(t, corebroker.IsErrClientNotConnected(err))

	var busy *QueueBusyError
	require.True(t, errors.As(err, &busy))
	refused := busy.Of(ds)
	require.Len(t, refused, 2)
	assert.Equal(t, uint64(11), refused[0].Message.BrokerMeta.Queue.Offset)
	assert.Equal(t, uint64(12), refused[1].Message.BrokerMeta.Queue.Offset)
}

// Of separates callers sharing one coalesced batch error.
func TestQueueBusyErrorOfFiltersByIdentity(t *testing.T) {
	mine := []QueueDelivery{busyDelivery("c1", "q", "g", 5), busyDelivery("c1", "q", "g", 6)}
	other := []QueueDelivery{busyDelivery("c2", "q", "g", 5), busyDelivery("c1", "q2", "g", 6), busyDelivery("c1", "q", "g2", 6)}

	err := NewQueueBusyError(other, testFull)
	assert.Empty(t, err.Of(mine), "same offsets of another client, queue or group are not mine")

	err = NewQueueBusyError(append([]QueueDelivery{mine[1]}, other...), testFull)
	got := err.Of(mine)
	require.Len(t, got, 1)
	assert.Equal(t, uint64(6), got[0].Message.BrokerMeta.Queue.Offset)
}
