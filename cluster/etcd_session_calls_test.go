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
	clientv3 "go.etcd.io/etcd/client/v3"
)

const methodTxn = "KV/Txn"

// etcdCalls returns the calls per method made since before.
func etcdCalls(c *EtcdCluster, before EtcdStats) map[string]uint64 {
	prev := map[string]uint64{}
	for _, m := range before.Methods {
		prev[m.Method] = m.Count
	}
	out := map[string]uint64{}
	for _, m := range c.EtcdStats().Methods {
		if d := m.Count - prev[m.Method]; d > 0 {
			out[m.Method] = d
		}
	}
	return out
}

func storedFilters(t *testing.T, c *EtcdCluster, clientID string) []string {
	t.Helper()
	subs, err := c.GetSubscriptionsForClient(context.Background(), clientID)
	require.NoError(t, err)
	filters := make([]string, 0, len(subs))
	for _, s := range subs {
		filters = append(filters, s.Filter)
	}
	return filters
}

func TestAcquireFreshSessionPurgesRoutes(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const id = "fresh-client"
	subsKey := subscriptionsPrefix + id

	// Orphaned routes and no owner: the claim drops them in the same transaction.
	require.NoError(t, c.AddSubscription(ctx, id, "a/#", 1, storage.SubscribeOptions{}))
	before := c.EtcdStats()
	require.NoError(t, c.AcquireFreshSession(ctx, id, c.nodeID))
	assert.Equal(t, map[string]uint64{methodTxn: 1}, etcdCalls(c, before))
	assert.False(t, etcdKeyExists(t, c, subsKey))
	assert.Equal(t, c.nodeID, etcdValue(t, c, sessionOwnerKey(id)))

	// Renewing this node's own claim purges as well.
	require.NoError(t, c.AddSubscription(ctx, id, "b/#", 1, storage.SubscribeOptions{}))
	require.NoError(t, c.AcquireFreshSession(ctx, id, c.nodeID))
	assert.False(t, etcdKeyExists(t, c, subsKey))

	// A plain claim keeps them.
	require.NoError(t, c.AddSubscription(ctx, id, "c/#", 1, storage.SubscribeOptions{}))
	require.NoError(t, c.AcquireSession(ctx, id, c.nodeID))
	assert.Equal(t, []string{"c/#"}, storedFilters(t, c, id))
}

func TestAcquireFreshSessionLeavesAnotherOwnersRoutes(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const id = "owned-client"

	_, err := c.client.Put(ctx, sessionOwnerKey(id), "other-node")
	require.NoError(t, err)
	require.NoError(t, c.AddSubscription(ctx, id, "a/#", 1, storage.SubscribeOptions{}))

	var owned *SessionOwnedError
	require.ErrorAs(t, c.AcquireFreshSession(ctx, id, c.nodeID), &owned)
	assert.Equal(t, "other-node", owned.Owner)
	assert.Equal(t, []string{"a/#"}, storedFilters(t, c, id))
}

func TestEndSession(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Owner: routes and claim go in one transaction.
	const mine = "end-mine"
	require.NoError(t, c.AcquireSession(ctx, mine, c.nodeID))
	require.NoError(t, c.AddSubscription(ctx, mine, "a/#", 1, storage.SubscribeOptions{}))
	before := c.EtcdStats()
	require.NoError(t, c.EndSession(ctx, mine))
	assert.Equal(t, map[string]uint64{methodTxn: 1}, etcdCalls(c, before))
	assert.False(t, etcdKeyExists(t, c, sessionOwnerKey(mine)))
	assert.False(t, etcdKeyExists(t, c, subscriptionsPrefix+mine))
	c.ownerCacheMu.RLock()
	_, cached := c.ownerCache[mine]
	c.ownerCacheMu.RUnlock()
	assert.False(t, cached)

	// Not the owner: the claim stays and the routes are removed, as RemoveAllSubscriptions did.
	const theirs = "end-theirs"
	_, err := c.client.Put(ctx, sessionOwnerKey(theirs), "other-node")
	require.NoError(t, err)
	require.NoError(t, c.AddSubscription(ctx, theirs, "a/#", 1, storage.SubscribeOptions{}))
	require.NoError(t, c.EndSession(ctx, theirs))
	assert.Equal(t, "other-node", etcdValue(t, c, sessionOwnerKey(theirs)))
	assert.False(t, etcdKeyExists(t, c, subscriptionsPrefix+theirs))
}

func TestAddSubscriptionCallsAndStaleCache(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Nothing cached, nothing stored: one transaction, no read.
	before := c.EtcdStats()
	require.NoError(t, c.AddSubscription(ctx, "calls-new", "a/#", 1, storage.SubscribeOptions{}))
	assert.Equal(t, map[string]uint64{methodTxn: 1}, etcdCalls(c, before))

	// Stored routes the cache has not seen yet: the failed guess returns the
	// stored value, which is merged, not overwritten.
	const stale = "calls-stale"
	data := `[{"ClientID":"calls-stale","Filter":"old/#","QoS":1}]`
	_, err := c.client.Put(ctx, subscriptionsPrefix+stale, data)
	require.NoError(t, err)
	// Let the watch apply the put first, or it can refill the cache after the delete below.
	require.Eventually(t, func() bool { return !c.cachedNoSubscriptions(stale) }, 5*time.Second, 10*time.Millisecond)
	c.subCacheMu.Lock()
	delete(c.clientSubs, stale) // watch not applied yet
	c.subCacheMu.Unlock()
	before = c.EtcdStats()
	require.NoError(t, c.AddSubscription(ctx, stale, "new/#", 1, storage.SubscribeOptions{}))
	assert.Equal(t, map[string]uint64{methodTxn: 2}, etcdCalls(c, before))
	assert.ElementsMatch(t, []string{"old/#", "new/#"}, storedFilters(t, c, stale))

	// A known, unchanged route writes nothing.
	require.Eventually(t, func() bool { return !c.cachedNoSubscriptions(stale) }, 5*time.Second, 10*time.Millisecond)
	rev := func() int64 {
		resp, err := c.client.Get(ctx, subscriptionsPrefix+stale, clientv3.WithCountOnly())
		require.NoError(t, err)
		return resp.Header.Revision
	}
	r0 := rev()
	require.NoError(t, c.AddSubscription(ctx, stale, "new/#", 1, storage.SubscribeOptions{}))
	assert.Equal(t, r0, rev())
}
