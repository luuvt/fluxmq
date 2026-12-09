// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func methodStats(t *testing.T, s EtcdStats, name string) EtcdMethodStats {
	t.Helper()
	for _, m := range s.Methods {
		if m.Method == name {
			return m
		}
	}
	t.Fatalf("no stats for %s in %+v", name, s.Methods)
	return EtcdMethodStats{}
}

func TestEtcdStatsBuckets(t *testing.T) {
	s := newEtcdStats()
	s.observe("KV/Range", 500*time.Microsecond, nil)
	s.observe("KV/Range", 20*time.Millisecond, nil)
	s.observe("KV/Range", 10*time.Second, errors.New("timeout"))
	s.observe("KV/Txn", 3*time.Millisecond, nil)

	snap := s.snapshot()
	require.Len(t, snap.Methods, 2)
	r := methodStats(t, snap, "KV/Range")
	assert.Equal(t, uint64(3), r.Count)
	assert.Equal(t, uint64(1), r.Errors)
	assert.InDelta(t, 10.0205, r.Sum, 1e-6)
	// Cumulative: 1 at <=1ms, 2 from <=25ms on, the 10 s call only in +Inf (Count).
	assert.Equal(t, []uint64{1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2}, r.Buckets)
	assert.Equal(t, uint64(1), methodStats(t, snap, "KV/Txn").Buckets[2])
}

func TestEtcdInterceptorsExcludeSlotWait(t *testing.T) {
	s := newEtcdStats()
	limit := kvLimitInterceptor(1, s)
	timed := metricsInterceptor(s)
	chain := func(ctx context.Context, method string, inv grpc.UnaryInvoker) error {
		return limit(ctx, method, nil, nil, nil, func(ctx context.Context, m string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			return timed(ctx, m, req, reply, cc, inv, opts...)
		})
	}
	release := make(chan struct{})
	slow := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		<-release
		return nil
	}
	fast := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return nil }

	done := make(chan struct{})
	go func() {
		assert.NoError(t, chain(context.Background(), etcdKVMethodPrefix+"Txn", slow))
		close(done)
	}()
	require.Eventually(t, func() bool { return s.snapshot().KVInflight == 1 }, 5*time.Second, time.Millisecond)

	waited := make(chan struct{})
	go func() {
		assert.NoError(t, chain(context.Background(), etcdKVMethodPrefix+"Range", fast))
		close(waited)
	}()
	time.Sleep(100 * time.Millisecond)
	close(release)
	<-done
	<-waited

	snap := s.snapshot()
	assert.Zero(t, snap.KVInflight)
	assert.GreaterOrEqual(t, snap.KVWaitTotal, 0.09, "Range waited for the Txn's slot")
	r := methodStats(t, snap, "KV/Range")
	assert.Equal(t, uint64(1), r.Count)
	assert.Less(t, r.Sum, 0.05, "slot wait is not counted as etcd time")
	assert.Equal(t, uint64(1), methodStats(t, snap, "KV/Txn").Count)

	// Non-KV calls are timed but take no slot.
	require.NoError(t, chain(context.Background(), "/etcdserverpb.Lease/LeaseGrant", fast))
	assert.Equal(t, uint64(1), methodStats(t, s.snapshot(), "Lease/LeaseGrant").Count)
}
