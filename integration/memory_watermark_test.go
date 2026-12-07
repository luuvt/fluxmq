// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"runtime/debug"
	"runtime/metrics"
	"testing"
	"time"

	"github.com/absmach/fluxmq/server/memguard"
	"github.com/absmach/fluxmq/server/tcp"
	"github.com/absmach/fluxmq/testutil"
	"github.com/stretchr/testify/require"
)

func TestMemoryWatermarkRefusesNewConnections(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	b, addr := startQueuedBroker(t, tcp.Config{SendQueueSize: 16})
	node := &testutil.TestNode{TCPAddr: addr}

	existing := testutil.NewTestMQTTClient(t, node, "before-overload")
	require.NoError(t, existing.Connect(true))
	defer existing.Disconnect() //nolint:errcheck // test cleanup

	// A limit this close to current use puts the guard over its high
	// watermark at once. The guard keeps the limit it read, so the process
	// limit is restored straight away.
	used := runtimeMemory()
	prev := debug.SetMemoryLimit(int64(used + used/20))
	guard := memguard.New(0.8, 0.7, nil)
	debug.SetMemoryLimit(prev)
	require.NotNil(t, guard)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go guard.Run(ctx)
	require.Eventually(t, guard.Overloaded, 2*time.Second, 10*time.Millisecond)
	b.SetOverloadGuard(guard)

	refused := testutil.NewTestMQTTClient(t, node, "during-overload")
	err := refused.Connect(true)
	require.ErrorContains(t, err, "CONNACK rejected with code 3")
	require.EqualValues(t, 1, b.Stats().GetOverloadRejects())

	// Clients already connected keep working.
	require.NoError(t, existing.Publish("wm/test", 0, []byte("still here"), false))
	require.True(t, existing.IsConnected())
}

// runtimeMemory is the memory GOMEMLIMIT counts.
func runtimeMemory() uint64 {
	s := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64() - s[1].Value.Uint64()
}
