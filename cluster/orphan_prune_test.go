// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/absmach/fluxmq/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// orphanSetup leaves clientID with a cached subscription and a just-deleted owner key, as a node shutdown does.
func orphanSetup(t *testing.T, c *EtcdCluster, clientID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.Eventually(t, func() bool { return c.IsLeader(ctx) }, recoveryWait, pollInterval, "single node never became leader")
	require.NoError(t, c.AcquireSession(ctx, clientID, c.nodeID))
	require.NoError(t, c.AddSubscription(ctx, clientID, "m/#", 1, storage.SubscribeOptions{}))
	require.NoError(t, c.ReleaseSession(ctx, clientID))
	require.Eventually(t, func() bool {
		c.orphans.mu.Lock()
		_, queued := c.orphans.due[clientID]
		c.orphans.mu.Unlock()
		_, owned := c.cachedSessionOwner(clientID)
		return queued && !owned && !c.cachedNoSubscriptions(clientID)
	}, recoveryWait, pollInterval, "owner delete was not queued as an orphan candidate")
}

func subCount(t *testing.T, c *EtcdCluster, clientID string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	subs, err := c.GetSubscriptionsForClient(ctx, clientID)
	require.NoError(t, err)
	return len(subs)
}

func TestPruneDueOrphansRemovesOwnerlessRoutesAfterDelay(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	orphanSetup(t, c, "orphan-due")

	c.pruneDueOrphans(time.Now())
	assert.Equal(t, 1, subCount(t, c, "orphan-due"), "routes must survive until the grace delay passes")

	c.pruneDueOrphans(time.Now().Add(orphanPruneDelay + time.Second))
	assert.Equal(t, 0, subCount(t, c, "orphan-due"), "ownerless routes must be pruned after the delay")
}

func TestPruneDueOrphansKeepsReconnectedClient(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	orphanSetup(t, c, "orphan-back")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, c.AcquireSession(ctx, "orphan-back", c.nodeID))

	c.pruneDueOrphans(time.Now().Add(orphanPruneDelay + time.Second))
	assert.Equal(t, 1, subCount(t, c, "orphan-back"), "a client that reconnected must keep its routes")
}

func TestPruneDueOrphansHoldsWhenCacheMissesOwner(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	orphanSetup(t, c, "orphan-stale")

	// Owner is back in etcd but the cache has not seen it: the txn guard must still hold.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.client.Put(ctx, sessionOwnerKey("orphan-stale"), testOtherNode)
	require.NoError(t, err)
	c.ownerCacheMu.Lock()
	delete(c.ownerCache, "orphan-stale")
	c.ownerCacheMu.Unlock()

	c.pruneDueOrphans(time.Now().Add(orphanPruneDelay + time.Second))
	assert.Equal(t, 1, subCount(t, c, "orphan-stale"), "routes of a client with a live owner key must survive")
}

func TestSelfHealDoesNotRewritePresentNodeKey(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	key := nodesPrefix + c.nodeID
	require.Eventually(t, func() bool {
		_, tracked := c.getLeasedKey(key)
		return tracked && etcdKeyExists(t, c, key)
	}, recoveryWait, pollInterval, "node metadata key was never registered")
	before, err := c.client.Get(ctx, key)
	require.NoError(t, err)

	c.selfHealLeasedKeys()

	after, err := c.client.Get(ctx, key)
	require.NoError(t, err)
	require.Len(t, after.Kvs, 1)
	assert.Equal(t, before.Kvs[0].ModRevision, after.Kvs[0].ModRevision, "a present node key must not be rewritten")
}

func TestSelfHealRestoresMissingNodeKey(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	key := nodesPrefix + c.nodeID
	require.Eventually(t, func() bool {
		_, tracked := c.getLeasedKey(key)
		return tracked && etcdKeyExists(t, c, key)
	}, recoveryWait, pollInterval, "node metadata key was never registered")
	_, err := c.client.Delete(ctx, key)
	require.NoError(t, err)

	c.selfHealLeasedKeys()
	assert.True(t, etcdKeyExists(t, c, key), "a missing node key must be restored")
}

func TestLeasedKeyScanPrefix(t *testing.T) {
	assert.Equal(t, nodesPrefix, leasedKeyScanPrefix(nodesPrefix+"n1"))
	assert.Equal(t, queueConsumersPrefix, leasedKeyScanPrefix(queueConsumersPrefix+"q/g/c"))
	assert.Equal(t, sessionsPrefix, leasedKeyScanPrefix(sessionTakeoverKey("c")))
	assert.Equal(t, "/other/k", leasedKeyScanPrefix("/other/k"))
}
