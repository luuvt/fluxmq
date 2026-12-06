// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package consumer

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/absmach/fluxmq/message"
	memlog "github.com/absmach/fluxmq/queue/storage/memory/log"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A full pending entry list pauses claims and is reported once per interval,
// naming the consumer that holds the entries (P0-2 A4).
func TestClaimReportsFullPELOnce(t *testing.T) {
	ctx := context.Background()
	store := &groupStore{Store: memlog.New()}
	require.NoError(t, store.CreateQueue(ctx, types.DefaultQueueConfig("jobs", "jobs/#")))
	for range 5 {
		_, err := store.Append(ctx, "jobs", message.New("jobs", []byte("p")))
		require.NoError(t, err)
	}
	group := types.NewConsumerGroupState("jobs", "workers", "")
	group.SetConsumer("slow", &types.ConsumerInfo{ID: "slow", ClientID: "slow"})
	require.NoError(t, store.CreateConsumerGroup(ctx, group))

	var logs bytes.Buffer
	m := NewManager(store, store, Config{
		VisibilityTimeout: time.Minute,
		MaxDeliveryCount:  5,
		ClaimBatchSize:    10,
		StealBatchSize:    5,
		MaxPELSize:        2,
		Logger:            slog.New(slog.NewTextHandler(&logs, nil)),
	})

	msgs, err := m.ClaimBatch(ctx, "jobs", "workers", "slow", nil, 5)
	require.NoError(t, err)
	assert.Len(t, msgs, 2, "claims stop at the cap")

	for range 3 {
		msgs, _ = m.ClaimBatch(ctx, "jobs", "workers", "slow", nil, 5)
		assert.Empty(t, msgs)
	}

	out := logs.String()
	assert.Equal(t, 1, strings.Count(out, "pending entry list full"), "rate-limited: %s", out)
	assert.Contains(t, out, "top_consumer=slow")
	assert.Contains(t, out, "top_consumer_pending=2")
	assert.Contains(t, out, "limit=2")
}

func TestTopPendingConsumer(t *testing.T) {
	g := types.NewConsumerGroupState("q", "g", "")
	id, n := g.TopPendingConsumer()
	assert.Empty(t, id)
	assert.Zero(t, n)

	g.ReplacePEL(map[string][]*types.PendingEntry{
		"a": {{Offset: 1}},
		"b": {{Offset: 2}, {Offset: 3}},
		"c": {{Offset: 4}, {Offset: 5}},
	})
	id, n = g.TopPendingConsumer()
	assert.Equal(t, "b", id, "ties break by ID for a stable report")
	assert.Equal(t, 2, n)
}
