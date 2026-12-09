// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/absmach/fluxmq/message"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/require"
)

const migratedInflightTopic = "migrated/inflight"

// migratedStateWithInflight is a session taken over from another node with
// one outbound QoS 1 message its previous connection never got acknowledged.
func migratedStateWithInflight(t *testing.T) *clusterv1.SessionState {
	t.Helper()
	env := message.NewDelivery(migratedInflightTopic, []byte("unacked"), 1, false)
	encoded, err := message.MarshalBinary(env)
	require.NoError(t, err)
	state := migratedState("")
	state.InflightMessages = []*clusterv1.InflightMessage{{
		PacketId:  7,
		Timestamp: time.Now().UnixNano(),
		Envelope:  encoded,
	}}
	return state
}

// runConnect starts a CONNECT and returns the connection once the handler is
// reading from it; the cleanup closes it and waits for the handler.
func runConnect(t *testing.T, handle func(*syncConn) error) *syncConn {
	t.Helper()
	conn := newSyncConn()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		handle(conn) //nolint:errcheck // ends when the connection is closed
	}()
	t.Cleanup(func() {
		conn.Close()
		wg.Wait()
	})
	select {
	case <-conn.reading:
	case <-time.After(5 * time.Second):
		t.Fatal("CONNECT was not accepted")
	}
	return conn
}

// resentPublish waits for the migrated inflight message to go out again with
// DUP set, well before the periodic retry could send it.
func resentPublish(t *testing.T, conn *syncConn) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, p := range conn.writtenPackets() {
			switch pub := p.(type) {
			case *v3.Publish:
				if pub.TopicName == migratedInflightTopic && pub.ID == 7 && pub.Dup {
					return true
				}
			case *v5.Publish:
				if pub.TopicName == migratedInflightTopic && pub.ID == 7 && pub.Dup {
					return true
				}
			}
		}
		return false
	}, 2*time.Second, 10*time.Millisecond, "migrated inflight message was not resent on resume")
}

func TestCrossNodeTakeoverReportsSessionPresentV3(t *testing.T) {
	cl := &takeoverCluster{state: migratedStateWithInflight(t)}
	b := NewBroker(memory.New(), cl)
	t.Cleanup(func() { _ = b.Close() })
	h := newV3Handler(b)

	conn := runConnect(t, func(c *syncConn) error {
		return h.HandleConnect(context.Background(), c, v3Connect("v3-migrating"))
	})

	var ack *v3.ConnAck
	for _, p := range conn.writtenPackets() {
		if a, ok := p.(*v3.ConnAck); ok {
			ack = a
		}
	}
	require.NotNil(t, ack, "no CONNACK")
	require.Equal(t, byte(v3.ConnAckAccepted), ack.ReturnCode)
	require.True(t, ack.SessionPresent, "a session taken over from another node is present [MQTT-3.2.2-2]")
	resentPublish(t, conn)
}

func TestCrossNodeTakeoverReportsSessionPresentV5(t *testing.T) {
	cl := &takeoverCluster{state: migratedStateWithInflight(t)}
	b := NewBroker(memory.New(), cl)
	t.Cleanup(func() { _ = b.Close() })
	h := newV5Handler(b)

	conn := runConnect(t, func(c *syncConn) error {
		return h.HandleConnect(context.Background(), c, v5Connect("v5-migrating", "", nil))
	})

	var ack *v5.ConnAck
	for _, p := range conn.writtenPackets() {
		if a, ok := p.(*v5.ConnAck); ok {
			ack = a
		}
	}
	require.NotNil(t, ack, "no CONNACK")
	require.Equal(t, byte(v5.ConnAckSuccess), ack.ReasonCode)
	require.True(t, ack.SessionPresent, "a session taken over from another node is present [MQTT-3.2.2-2]")
	resentPublish(t, conn)
}

func TestCrossNodeTakeoverCleanStartIsNotPresent(t *testing.T) {
	cl := &takeoverCluster{state: migratedStateWithInflight(t)}
	b := NewBroker(memory.New(), cl)
	t.Cleanup(func() { _ = b.Close() })
	h := newV5Handler(b)

	connect := v5Connect("v5-clean", "", nil)
	connect.CleanStart = true
	conn := runConnect(t, func(c *syncConn) error {
		return h.HandleConnect(context.Background(), c, connect)
	})

	var ack *v5.ConnAck
	for _, p := range conn.writtenPackets() {
		if a, ok := p.(*v5.ConnAck); ok {
			ack = a
		}
	}
	require.NotNil(t, ack, "no CONNACK")
	require.False(t, ack.SessionPresent, "Clean Start discards the migrated session")
}
