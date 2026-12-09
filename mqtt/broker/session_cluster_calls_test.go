// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"

	"github.com/absmach/fluxmq/mqtt/session"
	"github.com/absmach/fluxmq/storage"
	"github.com/stretchr/testify/require"
)

// combinedSpyCluster also implements cluster.FreshSessionClaimer and cluster.SessionEnder.
type combinedSpyCluster struct {
	cleanupSpyCluster
	freshAcquires, ends, subReads int
}

func (c *combinedSpyCluster) AcquireFreshSession(context.Context, string, string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.owner = true
	c.freshAcquires++
	return nil
}

func (c *combinedSpyCluster) EndSession(context.Context, string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.owner = false
	c.ends++
	return nil
}

func (c *combinedSpyCluster) GetSubscriptionsForClient(context.Context, string) ([]*storage.Subscription, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.subReads++
	return nil, nil
}

func TestCleanSessionUsesCombinedClusterCalls(t *testing.T) {
	cl := &combinedSpyCluster{}
	b := NewBroker(nil, cl)
	defer b.Close()

	const clientID = "combined-calls"
	_, _, err := b.CreateSession(clientID, 4, session.Options{CleanStart: true})
	require.NoError(t, err)
	// Replacing it ends the old session and claims a fresh one.
	_, _, err = b.CreateSession(clientID, 4, session.Options{CleanStart: true})
	require.NoError(t, err)

	cl.mu.Lock()
	defer cl.mu.Unlock()
	require.True(t, cl.owner)
	require.Equal(t, 2, cl.freshAcquires)
	require.Equal(t, 1, cl.ends)
	require.Zero(t, cl.acquires, "plain AcquireSession not used for a fresh session")
	require.Zero(t, cl.releases)
	require.Zero(t, cl.removeAllSubscriptionsCalls)
	require.Zero(t, cl.subReads, "the claim purges orphaned routes; no separate read")
}
