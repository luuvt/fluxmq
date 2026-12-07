// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"context"
	"errors"
	"fmt"
	"testing"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/queue/types"
)

func busyTestDelivery(offset uint64) cluster.QueueDelivery {
	env := message.New("t", nil)
	env.BrokerMeta.Queue = message.QueueMetadata{Name: "q", GroupID: "g", Offset: offset}
	return cluster.QueueDelivery{ClientID: "c", Message: env}
}

func TestBusyCommitCursor(t *testing.T) {
	ds := []cluster.QueueDelivery{busyTestDelivery(12), busyTestDelivery(11)}
	err := cluster.NewQueueBusyError(ds, "full")

	if c, ok := busyCommitCursor(err, 10); !ok || c != 11 {
		t.Fatalf("cursor = %d, %v; want 11, true", c, ok)
	}
	if _, ok := busyCommitCursor(err, 11); ok {
		t.Fatal("nothing delivered before the refusal: no commit")
	}
	if _, ok := busyCommitCursor(fmt.Errorf("wrapped: %w", corebroker.ErrConsumerBusy), 0); ok {
		t.Fatal("a busy error without offsets must not commit")
	}
	if _, ok := busyCommitCursor(errors.New("other"), 0); ok {
		t.Fatal("a non-busy error must not commit")
	}
}

func TestBusyRest(t *testing.T) {
	rest := []cluster.QueueDelivery{busyTestDelivery(3), busyTestDelivery(4)}
	err := busyRest(fmt.Errorf("x: %w", corebroker.ErrConsumerBusy), rest)
	var busy *cluster.QueueBusyError
	if !errors.As(err, &busy) || len(busy.Undelivered) != 2 || busy.Undelivered[0].Offset != 3 {
		t.Fatalf("busyRest = %v", err)
	}
	plain := errors.New("boom")
	if got := busyRest(plain, rest); !errors.Is(got, plain) || got.Error() != plain.Error() {
		t.Fatalf("non-busy error must pass through, got %v", got)
	}
}

// busyAfter delivers the first n messages, then reports the consumer busy.
type busyAfter struct {
	n, count int
}

func (d *busyAfter) Deliver(context.Context, string, *message.Envelope) error {
	if d.count >= d.n {
		return fmt.Errorf("full: %w", corebroker.ErrConsumerBusy)
	}
	d.count++
	return nil
}

func (d *busyAfter) HasDeliveryTarget(string) bool { return true }

func newBusyStream(t *testing.T, local Deliverer, remote RemoteRouter, consumer *types.ConsumerInfo) (*DeliveryEngine, *mockGroupStore) {
	t.Helper()
	engine, logStore, groupStore := newTestEngine(t, local, remote)
	ctx := context.Background()
	cfg := types.DefaultQueueConfig("events", "$queue/events/#")
	cfg.Type = types.QueueTypeStream
	logStore.CreateQueue(ctx, cfg) //nolint:errcheck // test setup
	group := types.NewConsumerGroupState("events", "readers", "")
	group.Mode = types.GroupModeStream
	group.SetConsumer(consumer.ID, consumer)
	groupStore.CreateConsumerGroup(ctx, group) //nolint:errcheck // test setup
	for i := range 5 {
		logStore.Append(ctx, "events", newQueueEnvelope(fmt.Sprint(i), testEventsTopic, []byte("p"))) //nolint:errcheck // test setup
	}
	return engine, groupStore
}

func assertBusyOutcome(t *testing.T, groupStore *mockGroupStore, consumerID string, wantCursor uint64) {
	t.Helper()
	g, err := groupStore.GetConsumerGroup(context.Background(), "events", "readers")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := g.GetConsumer(consumerID); !ok {
		t.Fatal("a busy consumer must stay registered")
	}
	if c := g.CursorView().Cursor; c != wantCursor {
		t.Fatalf("cursor = %d, want %d", c, wantCursor)
	}
}

// A local consumer that fills up mid-batch keeps its registration, and the
// cursor stops at the first refused record.
func TestDeliverStreamLocalBusyCommitsDeliveredPrefix(t *testing.T) {
	local := &busyAfter{n: 2}
	engine, groupStore := newBusyStream(t, local, nil, &types.ConsumerInfo{ID: "c1", ClientID: testClientOneID})

	engine.DeliverQueue(context.Background(), "events")
	assertBusyOutcome(t, groupStore, "c1", 2)

	local.n = 5
	engine.DeliverQueue(context.Background(), "events")
	assertBusyOutcome(t, groupStore, "c1", 5)
}

// A remote consumer refusing part of a batch: no eviction, no resend of what arrived.
func TestDeliverStreamRemoteBusyCommitsDeliveredPrefix(t *testing.T) {
	refused := make([]cluster.QueueDelivery, 0, 3)
	for off := uint64(2); off < 5; off++ {
		env := message.New("t", nil)
		env.BrokerMeta.Queue = message.QueueMetadata{Name: "events", GroupID: "readers", Offset: off}
		refused = append(refused, cluster.QueueDelivery{ClientID: testRemoteClientID, Message: env})
	}
	remote := &batchRemoteRouter{batchErr: cluster.NewQueueBusyError(refused, "full")}
	engine, groupStore := newBusyStream(t, nil, remote, &types.ConsumerInfo{
		ID: testRemoteConsumerID, ClientID: testRemoteClientID, ProxyNodeID: testNode2,
	})

	engine.DeliverQueue(context.Background(), "events")
	assertBusyOutcome(t, groupStore, testRemoteConsumerID, 2)
	if len(remote.removed) != 0 {
		t.Fatalf("busy must not unregister remotely, got %d", len(remote.removed))
	}
	if n := len(remote.routed); n != 5 {
		t.Fatalf("routed %d, want one batch of 5 and no per-message fallback", n)
	}
}

// A coalesced busy error about other callers' deliveries means this batch arrived.
func TestDeliverStreamRemoteBusyForOthersIsSuccess(t *testing.T) {
	env := message.New("t", nil)
	env.BrokerMeta.Queue = message.QueueMetadata{Name: "other", GroupID: "g", Offset: 0}
	remote := &batchRemoteRouter{batchErr: cluster.NewQueueBusyError(
		[]cluster.QueueDelivery{{ClientID: "someone-else", Message: env}}, "full")}
	engine, groupStore := newBusyStream(t, nil, remote, &types.ConsumerInfo{
		ID: testRemoteConsumerID, ClientID: testRemoteClientID, ProxyNodeID: testNode2,
	})

	engine.DeliverQueue(context.Background(), "events")
	assertBusyOutcome(t, groupStore, testRemoteConsumerID, 5)
}
