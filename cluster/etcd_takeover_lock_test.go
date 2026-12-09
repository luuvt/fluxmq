// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func lockToken(node string, at time.Time) string {
	return fmt.Sprintf("%s:%d", node, at.UnixNano())
}

func TestTakeoverLockStale(t *testing.T) {
	now := time.Now()
	assert.False(t, takeoverLockStale(lockToken("n", now.Add(-time.Second)), now))
	assert.True(t, takeoverLockStale(lockToken("n", now.Add(-2*takeoverLockStaleAfter)), now))
	assert.False(t, takeoverLockStale("winner", now), "unreadable token is never stale")
	assert.False(t, takeoverLockStale("n:abc", now))
}

func etcdValue(t *testing.T, c *EtcdCluster, key string) string {
	t.Helper()
	resp, err := c.client.Get(context.Background(), key)
	require.NoError(t, err)
	if len(resp.Kvs) == 0 {
		return ""
	}
	return string(resp.Kvs[0].Value)
}

// A lock its holder never released must not lock the client out for good.
func TestAcquireTakeoverLockReplacesStaleLock(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const clientID, fromNode = "stale-lock-client", "old-node"
	require.NoError(t, c.AcquireSession(ctx, clientID, fromNode))
	lockKey := sessionTakeoverKey(clientID)

	fresh := lockToken("other", time.Now())
	_, err := c.client.Put(ctx, lockKey, fresh)
	require.NoError(t, err)
	require.ErrorIs(t, c.acquireTakeoverLock(ctx, clientID, fromNode, lockKey, lockToken("me", time.Now())), ErrTakeoverInProgress)
	assert.Equal(t, fresh, etcdValue(t, c, lockKey), "a live lock is left alone")

	_, err = c.client.Put(ctx, lockKey, lockToken("other", time.Now().Add(-2*takeoverLockStaleAfter)))
	require.NoError(t, err)
	mine := lockToken("me", time.Now())
	require.NoError(t, c.acquireTakeoverLock(ctx, clientID, fromNode, lockKey, mine))
	assert.Equal(t, mine, etcdValue(t, c, lockKey))
	require.NoError(t, c.finalizeTakeover(ctx, clientID, fromNode, "new-node", lockKey, mine))
	assert.Equal(t, "new-node", etcdValue(t, c, sessionOwnerKey(clientID)))
}

// The owning node reclaiming its client clears a stale lock the same way.
func TestAcquireSessionClearsStaleTakeoverLock(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const clientID = "stale-claim-client"
	lockKey := sessionTakeoverKey(clientID)

	_, err := c.client.Put(ctx, lockKey, lockToken("other", time.Now()))
	require.NoError(t, err)
	require.ErrorIs(t, c.AcquireSession(ctx, clientID, c.nodeID), ErrTakeoverInProgress)

	_, err = c.client.Put(ctx, lockKey, lockToken("other", time.Now().Add(-2*takeoverLockStaleAfter)))
	require.NoError(t, err)
	require.NoError(t, c.AcquireSession(ctx, clientID, c.nodeID))
	assert.Equal(t, c.nodeID, etcdValue(t, c, sessionOwnerKey(clientID)))
	assert.False(t, etcdKeyExists(t, c, lockKey))
}

func TestKVLimitInterceptor(t *testing.T) {
	const limit = 2
	intercept := kvLimitInterceptor(limit, nil)
	var inflight, peak atomic.Int32
	release := make(chan struct{})
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		n := inflight.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		<-release
		inflight.Add(-1)
		return nil
	}

	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			assert.NoError(t, intercept(context.Background(), etcdKVMethodPrefix+"Txn", nil, nil, nil, invoker))
		})
	}
	require.Eventually(t, func() bool { return inflight.Load() == limit }, 5*time.Second, time.Millisecond)

	// A waiting call gives up with its context.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, intercept(ctx, etcdKVMethodPrefix+"Range", nil, nil, nil, invoker), context.DeadlineExceeded)

	// Other services are not limited.
	done := make(chan struct{})
	go func() {
		_ = intercept(context.Background(), "/etcdserverpb.Lease/LeaseGrant", nil, nil, nil,
			func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return nil })
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("lease call waited for a KV slot")
	}

	close(release)
	wg.Wait()
	assert.EqualValues(t, limit, peak.Load())
}
