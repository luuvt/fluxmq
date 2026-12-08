// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/message"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
	"github.com/absmach/fluxmq/mqtt/session"
	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/require"
)

// stallingTakeoverCluster reports every "remote-" client as owned by another
// node and holds each takeover until release is closed, the way a takeover
// waits on a slow peer during a reconnect storm.
type stallingTakeoverCluster struct {
	cluster.Cluster
	waiting atomic.Int32
	release chan struct{}
	err     error
}

func (c *stallingTakeoverCluster) NodeID() string { return "storm-local" }

func (c *stallingTakeoverCluster) GetSessionOwner(_ context.Context, clientID string) (string, bool, error) {
	if strings.HasPrefix(clientID, "remote-") {
		return "storm-peer", true, nil
	}
	return "", false, nil
}

func (c *stallingTakeoverCluster) TakeoverSession(ctx context.Context, _, _, _ string, _ *cluster.SessionIdentityGuard) (*clusterv1.SessionState, error) {
	c.waiting.Add(1)
	select {
	case <-c.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if c.err != nil {
		return nil, c.err
	}
	return nil, errors.New("peer gave up")
}

func (c *stallingTakeoverCluster) AcquireSession(context.Context, string, string) error { return nil }

func (c *stallingTakeoverCluster) ReleaseSession(context.Context, string) error { return nil }

func (c *stallingTakeoverCluster) RemoveAllSubscriptions(context.Context, string) error { return nil }

// ShareGroupMembers serves the $SYS stats publish that runs during the test.
func (*stallingTakeoverCluster) ShareGroupMembers(_ context.Context, _ string, dst []cluster.ShareMember) ([]cluster.ShareMember, error) {
	return dst, nil
}

func (*stallingTakeoverCluster) RoutePublishToClient(context.Context, string, string, *message.Envelope) error {
	return cluster.ErrClusterNotEnabled
}

func (c *stallingTakeoverCluster) GetSubscriptionsForClient(context.Context, string) ([]*storage.Subscription, error) {
	return nil, nil
}

// Takeovers stalled on a peer must not delay handing over an unrelated
// session. With the session lock sharded, every shard ends up held by a
// stalled CONNECT and the peer's request waits until they time out.
func TestStalledTakeoversDoNotBlockHandover(t *testing.T) {
	cl := &stallingTakeoverCluster{release: make(chan struct{})}
	b := NewBroker(memory.New(), cl)
	t.Cleanup(func() { _ = b.Close() })

	victim, _, err := b.CreateSession("local-victim", 5, session.Options{ExpiryInterval: 300})
	require.NoError(t, err)

	const stalled = 512
	var wg sync.WaitGroup
	for i := range stalled {
		wg.Go(func() {
			_, _, _ = b.CreateSession(fmt.Sprintf("remote-%d", i), 5, session.Options{ExpiryInterval: 300})
		})
	}
	defer wg.Wait()
	defer close(cl.release)
	require.Eventually(t, func() bool { return cl.waiting.Load() == stalled }, 5*time.Second, time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	state, err := b.GetSessionStateAndClose(ctx, victim.ID, nil)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Less(t, time.Since(start), time.Second)
	require.Nil(t, b.Get(victim.ID))
}

// A requester that gave up gets nothing, so the session must stay here.
func TestHandoverAfterRequesterGaveUpKeepsSession(t *testing.T) {
	b := NewBroker(memory.New(), nil)
	t.Cleanup(func() { _ = b.Close() })

	s, _, err := b.CreateSession("kept", 5, session.Options{ExpiryInterval: 300})
	require.NoError(t, err)
	conn := &mockConnection{}
	_, err = s.Connect(conn)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	state, err := b.GetSessionStateAndClose(ctx, s.ID, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, state)
	require.Same(t, s, b.Get(s.ID))
	require.True(t, s.IsConnected())
}

// A v5 client refused because its session is moving is told to retry.
func TestV5ConnectDuringFailedTakeoverIsServerBusy(t *testing.T) {
	for name, takeoverErr := range map[string]error{
		"takeover failed":      errors.New("peer timed out"),
		"takeover in progress": cluster.ErrTakeoverInProgress,
	} {
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			close(release)
			b := NewBroker(memory.New(), &stallingTakeoverCluster{release: release, err: takeoverErr})
			t.Cleanup(func() { _ = b.Close() })

			conn := newSyncConn()
			err := newV5Handler(b).HandleConnect(context.Background(), conn, v5Connect("remote-busy", "", nil))
			require.Error(t, err)

			var ack *v5.ConnAck
			for _, p := range conn.writtenPackets() {
				if a, ok := p.(*v5.ConnAck); ok {
					ack = a
				}
			}
			require.NotNil(t, ack)
			require.Equal(t, byte(v5.ConnAckServerBusy), ack.ReasonCode)
		})
	}
}
