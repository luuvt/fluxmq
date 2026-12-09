// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/absmach/fluxmq/storage"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestPruneOrphanedSubscriptions_RemovesEntryWithNoLiveOwner is the
// regression test for the production incident logged on 2026-09-08 in
// aiot_cloud's fluxmq upgrade notes: RoutePublish's cross-node routing
// permanently drops messages for a topic once a subscription entry
// outlives its session. AddSubscription's entries carry no lease (unlike
// AcquireSession's owner key), and the only existing cleanup --
// removeOrphanedClusterSubscriptions (mqtt/broker/session.go),
// claimOrphanedSessionState's helper -- only fires the next time the EXACT
// SAME client ID reconnects. AMQP 0.9.1 client IDs are
// "<remote-addr>@<sequence>" (a monotonic per-process counter, see
// amqp/broker/broker.go's nextConnectionID) and are never reused, so that
// lazy path can never reach them: once orphaned (an ungraceful disconnect,
// or -- before this fork's Broker.Close() fix -- any graceful broker
// restart), the entry is permanently stuck, and RoutePublish logs "skipped
// subscribers with unknown session owner" for it on every single matching
// publish, forever. Confirmed live: skipped=22, stable and climbing, on a
// production cluster whose broker had already been restarted with the
// Close() fix -- the fix stops NEW leaks, it does not clean up the ones
// already sitting in etcd from before it existed.
func TestPruneOrphanedSubscriptions_RemovesEntryWithNoLiveOwner(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// orphaned-client has a subscription but NO session owner key -- exactly
	// the state left behind by a dead AMQP connection whose ephemeral ID
	// will never reconnect to trigger the lazy claim-on-reconnect cleanup.
	require.NoError(t, c.AddSubscription(ctx, "orphaned-client", "m/#", 1, storage.SubscribeOptions{}))

	// live-client has both a subscription AND a live (leased) session owner
	// -- must survive the prune untouched.
	require.NoError(t, c.AcquireSession(ctx, "live-client", c.nodeID))
	require.NoError(t, c.AddSubscription(ctx, "live-client", "m/#", 1, storage.SubscribeOptions{}))

	c.pruneOrphanedSubscriptions()

	orphanedSubs, err := c.GetSubscriptionsForClient(ctx, "orphaned-client")
	require.NoError(t, err)
	require.Empty(t, orphanedSubs, "BUG: orphaned-client's subscription (no live owner) must be pruned")

	liveSubs, err := c.GetSubscriptionsForClient(ctx, "live-client")
	require.NoError(t, err)
	require.Len(t, liveSubs, 1, "live-client's subscription (live owner) must survive the prune")
}

// TestPruneOrphanedSubscriptions_NoSubscriptionsIsNoop guards against the
// prune pass erroring or panicking when there is nothing to prune -- it
// runs unconditionally on every reconcile tick (see reconcileSessionOwnerCache),
// so a clean cluster with zero subscriptions must be a true no-op.
func TestPruneOrphanedSubscriptions_NoSubscriptionsIsNoop(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	c.pruneOrphanedSubscriptions()
}

// An entry listed as ownerless must survive when its client reconnects, or
// re-subscribes, before the delete runs.
func TestPruneSubscriptionEntries_KeepsEntryChangedAfterListing(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	require.NoError(t, c.AddSubscription(ctx, "reconnected", "m/#", 1, storage.SubscribeOptions{}))
	require.NoError(t, c.AddSubscription(ctx, "resubscribed", "m/#", 1, storage.SubscribeOptions{}))
	require.NoError(t, c.AddSubscription(ctx, "orphaned", "m/#", 1, storage.SubscribeOptions{}))

	listed, err := c.client.Get(ctx, subscriptionsPrefix, clientv3.WithPrefix(), clientv3.WithKeysOnly())
	require.NoError(t, err)

	require.NoError(t, c.AcquireSession(ctx, "reconnected", c.nodeID))
	require.NoError(t, c.AddSubscription(ctx, "resubscribed", "a/#", 1, storage.SubscribeOptions{}))

	pruned, err := c.pruneSubscriptionEntries(ctx, listed.Kvs, map[string]struct{}{})
	require.NoError(t, err)
	require.Equal(t, 1, pruned)

	for id, want := range map[string]int{"reconnected": 1, "resubscribed": 2, "orphaned": 0} {
		subs, err := c.GetSubscriptionsForClient(ctx, id)
		require.NoError(t, err)
		require.Len(t, subs, want, id)
	}
}

// Re-subscribing with identical options must not write to etcd: devices do it
// on every reconnect.
func TestAddSubscription_UnchangedDoesNotWrite(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key := subscriptionsPrefix + "dev"
	rev := func() int64 {
		resp, err := c.client.Get(ctx, key)
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		return resp.Kvs[0].ModRevision
	}
	opts := storage.SubscribeOptions{NoLocal: true, ConsumerGroup: "g"}

	require.NoError(t, c.AddSubscription(ctx, "dev", "m/#", 1, opts))
	first := rev()
	require.NoError(t, c.AddSubscription(ctx, "dev", "m/#", 1, opts))
	require.Equal(t, first, rev(), "identical re-subscribe wrote to etcd")

	require.NoError(t, c.AddSubscription(ctx, "dev", "m/#", 0, opts))
	changedQoS := rev()
	require.Greater(t, changedQoS, first, "QoS change was not written")

	opts.ConsumerGroup = "h"
	require.NoError(t, c.AddSubscription(ctx, "dev", "m/#", 0, opts))
	require.Greater(t, rev(), changedQoS, "options change was not written")

	require.NoError(t, c.AddSubscription(ctx, "dev", "n/#", 0, opts))
	subs, err := c.GetSubscriptionsForClient(ctx, "dev")
	require.NoError(t, err)
	require.Len(t, subs, 2)
	require.Equal(t, byte(0), subs[0].QoS)
	require.Equal(t, "h", subs[0].Options.ConsumerGroup)
}
