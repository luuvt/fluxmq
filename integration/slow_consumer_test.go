// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/absmach/fluxmq/mqtt/broker"
	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	"github.com/absmach/fluxmq/server/tcp"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/absmach/fluxmq/testutil"
	"github.com/stretchr/testify/require"
)

// startQueuedBroker runs an in-memory broker whose TCP listener uses async send
// queues, and returns its address.
func startQueuedBroker(t *testing.T, cfg tcp.Config) (*broker.Broker, string) {
	t.Helper()
	return startBrokerWithLogger(t, cfg, slog.New(slog.DiscardHandler))
}

// startBrokerWithLogger is startQueuedBroker with the broker logging to logger.
func startBrokerWithLogger(t *testing.T, cfg tcp.Config, logger *slog.Logger) (*broker.Broker, string) {
	t.Helper()
	b := broker.NewBroker(memory.New(), nil, broker.WithLogger(logger))
	cfg.Address = "127.0.0.1:0"
	cfg.Logger = logger
	srv := tcp.New(cfg, b)

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		if err := srv.Listen(ctx); err != nil && !errors.Is(err, context.Canceled) {
			t.Logf("TCP server error: %v", err)
		}
		close(stopped)
	}()
	require.Eventually(t, func() bool { return srv.Addr() != nil }, 2*time.Second, 10*time.Millisecond)
	t.Cleanup(func() {
		cancel()
		<-stopped
		b.Close()
	})
	return b, srv.Addr().String()
}

// rawSubscribe connects a v3.1.1 client, subscribes to topic at QoS 0 and
// returns the socket after reading CONNACK and SUBACK. rcvBuf > 0 shrinks the
// socket receive buffer so a reader that stops fills the broker queue quickly.
func rawSubscribe(t *testing.T, addr, clientID, topic string, rcvBuf int) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	if tc, ok := conn.(*net.TCPConn); ok && rcvBuf > 0 {
		require.NoError(t, tc.SetReadBuffer(rcvBuf))
	}

	var buf bytes.Buffer
	require.NoError(t, (&v3.Connect{
		FixedHeader:     packets.FixedHeader{PacketType: packets.ConnectType},
		ProtocolName:    "MQTT",
		ProtocolVersion: 4,
		ClientID:        clientID,
		CleanSession:    true,
	}).Pack(&buf))
	require.NoError(t, (&v3.Subscribe{
		FixedHeader: packets.FixedHeader{PacketType: packets.SubscribeType, QoS: 1},
		ID:          1,
		Topics:      []v3.Topic{{Name: topic, QoS: 0}},
	}).Pack(&buf))
	_, err = conn.Write(buf.Bytes())
	require.NoError(t, err)

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	head := make([]byte, 4+5) // CONNACK + SUBACK with one return code
	_, err = io.ReadFull(conn, head)
	require.NoError(t, err)
	require.Equal(t, byte(packets.ConnAckType<<4), head[0])
	require.Equal(t, byte(0), head[3], "CONNACK refused")
	require.Equal(t, byte(packets.SubAckType<<4), head[4])
	require.NoError(t, conn.SetReadDeadline(time.Time{}))
	return conn
}

func TestSlowConsumerDisconnected(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	b, addr := startQueuedBroker(t, tcp.Config{
		SendQueueSize:       16,
		SlowConsumerTimeout: time.Second,
	})

	const topic = "bp/slow"
	sub := rawSubscribe(t, addr, "slow-sub", topic, 4096)

	// Reads a trickle, so the queue frees a slot now and then but never drains.
	stopReader := make(chan struct{})
	defer close(stopReader)
	go func() {
		one := make([]byte, 64)
		for {
			select {
			case <-stopReader:
				return
			case <-time.After(100 * time.Millisecond):
			}
			if _, err := sub.Read(one); err != nil {
				return
			}
		}
	}()

	pub := testutil.NewTestMQTTClient(t, &testutil.TestNode{TCPAddr: addr}, "fast-pub")
	require.NoError(t, pub.Connect(true))
	defer pub.Disconnect() //nolint:errcheck // test cleanup

	payload := bytes.Repeat([]byte("x"), 16*1024)
	deadline := time.Now().Add(15 * time.Second)
	for b.Stats().GetSlowConsumerDisconnects() == 0 && time.Now().Before(deadline) {
		require.NoError(t, pub.Publish(topic, 0, payload, false))
	}

	require.EqualValues(t, 1, b.Stats().GetSlowConsumerDisconnects(), "slow subscriber was not disconnected")
	require.Positive(t, b.Stats().GetQoS0Dropped())
	require.True(t, pub.IsConnected(), "publisher must not be affected")

	// The broker tore the subscriber's session down; only the publisher is left.
	// The socket itself may still deliver bytes the kernel had buffered.
	require.Eventually(t, func() bool { return b.Stats().GetCurrentConnections() == 1 },
		5*time.Second, 20*time.Millisecond)
}

func TestFastConsumerNotDisconnected(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	b, addr := startQueuedBroker(t, tcp.Config{
		SendQueueSize:       16,
		SlowConsumerTimeout: time.Second,
	})

	const topic = "bp/fast"
	sub := rawSubscribe(t, addr, "fast-sub", topic, 0)
	go io.Copy(io.Discard, sub) //nolint:errcheck // drains until the test closes the socket

	pub := testutil.NewTestMQTTClient(t, &testutil.TestNode{TCPAddr: addr}, "pub")
	require.NoError(t, pub.Connect(true))
	defer pub.Disconnect() //nolint:errcheck // test cleanup

	payload := bytes.Repeat([]byte("x"), 1024)
	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) {
		require.NoError(t, pub.Publish(topic, 0, payload, false))
	}
	require.Zero(t, b.Stats().GetSlowConsumerDisconnects())
	t.Logf("qos0 dropped while saturated: %d", b.Stats().GetQoS0Dropped())
}
