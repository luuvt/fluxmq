// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/message"
	core "github.com/absmach/fluxmq/mqtt"
	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	"github.com/absmach/fluxmq/mqtt/session"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/absmach/fluxmq/storage/messages"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadWait(t *testing.T) {
	b := NewBroker(memory.New(), cluster.NewNoopCluster("n1"))
	t.Cleanup(func() { b.Close() })
	s, _, err := b.CreateSession("rw", 4, session.Options{})
	require.NoError(t, err)

	now := time.Now()
	assert.Equal(t, idleRetryCheckInterval, readWait(s, 0, now), "idle, no keep-alive")
	assert.InDelta(t, float64(6*time.Second), float64(readWait(s, 4*time.Second, now)), float64(50*time.Millisecond),
		"idle wait ends when the keep-alive window does")
	assert.Equal(t, time.Millisecond, readWait(s, 4*time.Second, now.Add(-10*time.Second)), "keep-alive already expired")

	require.NoError(t, s.Inflight().Add(1, message.NewDelivery("t", nil, 1, false), messages.Outbound))
	assert.Equal(t, retryCheckInterval, readWait(s, 0, now), "in flight")
	assert.Equal(t, retryCheckInterval, readWait(s, 60*time.Second, now), "in flight, long keep-alive")
	_, err = s.Inflight().Ack(1)
	require.NoError(t, err)
	assert.Equal(t, idleRetryCheckInterval, readWait(s, 0, now), "idle again after the ack")
}

// rwClient is a raw MQTT 3.1.1 client on a real TCP connection to b.
type rwClient struct {
	net.Conn
	r core.Connection
}

func dialRW(t *testing.T, b *Broker, clientID string, keepAlive uint16) *rwClient {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		HandleConnection(context.Background(), b, core.NewConnection(c, 64, false))
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { nc.Close() })
	c := &rwClient{Conn: nc, r: core.NewConnectionWithVersion(nc, 0, false, core.ProtocolV3)}
	c.send(t, &v3.Connect{
		FixedHeader:     packets.FixedHeader{PacketType: packets.ConnectType},
		ProtocolName:    protocolNameMQTT,
		ProtocolVersion: 4,
		CleanSession:    true,
		KeepAlive:       keepAlive,
		ClientID:        clientID,
	})
	pkt := c.read(t, 2*time.Second)
	require.Equal(t, byte(packets.ConnAckType), pkt.Type())
	return c
}

func (c *rwClient) send(t *testing.T, p packets.ControlPacket) {
	t.Helper()
	require.NoError(t, p.Pack(c.Conn))
}

func (c *rwClient) read(t *testing.T, within time.Duration) packets.ControlPacket {
	t.Helper()
	require.NoError(t, c.SetReadDeadline(time.Now().Add(within)))
	pkt, err := c.r.ReadPacket()
	require.NoError(t, err)
	return pkt
}

// readClosed waits for the broker to close the connection and reports when.
func (c *rwClient) readClosed(t *testing.T, within time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	require.NoError(t, c.SetReadDeadline(start.Add(within)))
	buf := make([]byte, 256)
	for {
		_, err := c.Conn.Read(buf)
		if err == nil {
			continue
		}
		var ne net.Error
		require.False(t, errors.As(err, &ne) && ne.Timeout(), "connection still open after %s", within)
		require.True(t, errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || isOpError(err), "read: %v", err)
		return time.Since(start)
	}
}

func isOpError(err error) bool {
	var oe *net.OpError
	return errors.As(err, &oe)
}

func TestIdleReaderEnforcesKeepAlive(t *testing.T) {
	b := NewBroker(memory.New(), cluster.NewNoopCluster("n1"))
	t.Cleanup(func() { b.Close() })
	c := dialRW(t, b, "ka", 1)

	// 1.5 × keep-alive with nothing in flight: the idle wait must not overshoot it.
	took := c.readClosed(t, 5*time.Second)
	assert.GreaterOrEqual(t, took, 1300*time.Millisecond)
	assert.Less(t, took, 2500*time.Millisecond)
}

func TestIdleReaderKeptAliveByPings(t *testing.T) {
	b := NewBroker(memory.New(), cluster.NewNoopCluster("n1"))
	t.Cleanup(func() { b.Close() })
	c := dialRW(t, b, "ping", 1)

	for range 4 {
		time.Sleep(700 * time.Millisecond)
		c.send(t, &v3.PingReq{FixedHeader: packets.FixedHeader{PacketType: packets.PingReqType}})
		require.Equal(t, byte(packets.PingRespType), c.read(t, time.Second).Type())
	}
}

func TestShutdownWakesIdleReaders(t *testing.T) {
	b := NewBroker(memory.New(), cluster.NewNoopCluster("n1"))
	t.Cleanup(func() { b.Close() })
	clients := []*rwClient{dialRW(t, b, "idle-1", 0), dialRW(t, b, "idle-2", 0)}

	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- b.Shutdown(context.Background(), 30*time.Second) }()

	for _, c := range clients {
		assert.Less(t, c.readClosed(t, 3*time.Second), time.Second, "an idle reader was not woken by Shutdown")
	}
	select {
	case err := <-done:
		require.NoError(t, err)
		assert.Less(t, time.Since(start), 3*time.Second)
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown kept waiting for idle clients")
	}
}

func TestIdleReaderRetriesUnackedQoS1(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out the 20s retry timeout")
	}
	b := NewBroker(memory.New(), cluster.NewNoopCluster("n1"))
	t.Cleanup(func() { b.Close() })
	c := dialRW(t, b, "retry", 0)
	c.send(t, &v3.Subscribe{
		FixedHeader: packets.FixedHeader{PacketType: packets.SubscribeType, QoS: 1},
		ID:          1,
		Topics:      []v3.Topic{{Name: "rw/t", QoS: 1}},
	})
	require.Equal(t, byte(packets.SubAckType), c.read(t, 2*time.Second).Type())

	// Let the reader settle into its idle wait before the delivery arrives.
	time.Sleep(1500 * time.Millisecond)
	require.NoError(t, b.Distribute("rw/t", []byte("x"), 1, false, nil))
	first, ok := c.read(t, 2*time.Second).(*v3.Publish)
	require.True(t, ok)
	sent := time.Now()
	require.False(t, first.Dup)

	again, ok := c.read(t, session.RetryTimeout+5*time.Second).(*v3.Publish)
	require.True(t, ok)
	took := time.Since(sent)
	assert.True(t, again.Dup)
	assert.Equal(t, first.ID, again.ID)
	assert.GreaterOrEqual(t, took, session.RetryTimeout-time.Second)
	assert.Less(t, took, session.RetryTimeout+2500*time.Millisecond, "retry was late")

	c.send(t, &v3.PubAck{FixedHeader: packets.FixedHeader{PacketType: packets.PubAckType}, ID: again.ID})
	require.Eventually(t, func() bool {
		s := b.Get("retry")
		return s != nil && !s.HasInflight()
	}, 2*time.Second, 20*time.Millisecond)
}

func TestShutdownPacesDisconnects(t *testing.T) {
	b := NewBroker(memory.New(), cluster.NewNoopCluster("n1"))
	t.Cleanup(func() { b.Close() })
	b.drainMinRate = 2
	clients := []*rwClient{dialRW(t, b, "pace-1", 0), dialRW(t, b, "pace-2", 0), dialRW(t, b, "pace-3", 0), dialRW(t, b, "pace-4", 0)}

	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- b.Shutdown(context.Background(), 30*time.Second) }()

	closed := make(chan time.Duration, len(clients))
	for _, c := range clients {
		go func() { c.readClosed(t, 5*time.Second); closed <- time.Since(start) }()
	}
	var first, last time.Duration
	for i := range clients {
		d := <-closed
		if i == 0 {
			first = d
		}
		last = d
	}
	// 4 sessions at 2/s: released 500 ms apart.
	assert.GreaterOrEqual(t, last-first, time.Second, "disconnects were not paced")
	assert.Less(t, last, 4*time.Second)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not finish after the paced drain")
	}
}
