// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	server := <-accepted
	require.NotNil(t, server)
	t.Cleanup(func() { client.Close(); server.Close() })
	return server, client
}

func pub(id uint16) *v3.Publish {
	return &v3.Publish{
		FixedHeader: packets.FixedHeader{PacketType: packets.PublishType, QoS: 1},
		TopicName:   "t",
		ID:          id,
		Payload:     []byte("p"),
	}
}

func readPub(t *testing.T, r Connection) *v3.Publish {
	t.Helper()
	pkt, err := r.ReadPacket()
	require.NoError(t, err)
	p, ok := pkt.(*v3.Publish)
	require.True(t, ok, "got %T", pkt)
	return p
}

func TestSendLoopExitsWhenIdleAndRestarts(t *testing.T) {
	server, client := tcpPair(t)
	c := NewConnectionWithVersion(server, 8, false, ProtocolV3).(*connection)
	r := NewConnectionWithVersion(client, 0, false, ProtocolV3)

	assert.False(t, c.senderRunning.Load(), "a new connection must not start a send loop")
	for round := range 5 {
		require.NoError(t, c.WriteDataPacket(pub(uint16(round+1)), nil))
		assert.Equal(t, uint16(round+1), readPub(t, r).ID)
		require.Eventually(t, func() bool { return !c.senderRunning.Load() }, time.Second, time.Millisecond,
			"round %d: the send loop stayed up while idle", round)
	}

	require.NoError(t, c.Close())
	select {
	case <-c.socketClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close on an idle connection did not close the socket")
	}
}

func TestSendLoopCloseDeliversQueuedControl(t *testing.T) {
	server, client := tcpPair(t)
	c := NewConnectionWithVersion(server, 8, false, ProtocolV3).(*connection)
	r := NewConnectionWithVersion(client, 0, false, ProtocolV3)

	// The loop is not running; Close must still flush the control packet and close.
	require.NoError(t, c.WritePacket(&v3.PingResp{FixedHeader: packets.FixedHeader{PacketType: packets.PingRespType}}))
	require.NoError(t, c.Close())
	pkt, err := r.ReadPacket()
	require.NoError(t, err)
	assert.Equal(t, byte(packets.PingRespType), pkt.Type())
	_, err = r.ReadPacket()
	assert.Error(t, err, "the socket stayed open after the drain")
}

// TestSendLoopStressOrder pushes from many producers with pauses that let the
// loop go idle between bursts, and checks every packet arrives once, in
// per-producer order.
func TestSendLoopStressOrder(t *testing.T) {
	const producers, perProducer = 8, 400
	server, client := tcpPair(t)
	c := NewConnectionWithVersion(server, 4, false, ProtocolV3).(*connection)
	r := NewConnectionWithVersion(client, 0, false, ProtocolV3)

	var sent atomic.Int64
	var wg sync.WaitGroup
	for p := range producers {
		wg.Go(func() {
			for i := range perProducer {
				id := uint16(p*perProducer + i + 1)
				var err error
				if i%3 == 0 {
					err = c.WritePacket(pub(id)) // control queue
				} else {
					err = c.WriteDataPacket(pub(id), func() { sent.Add(1) })
				}
				if err != nil {
					t.Errorf("producer %d: %v", p, err)
					return
				}
				if i%50 == 0 {
					time.Sleep(time.Millisecond)
				}
			}
		})
	}

	last := make([]int, producers)
	for i := range last {
		last[i] = -1
	}
	// Control packets may overtake data, so order is checked per queue.
	lastCtl := make([]int, producers)
	for i := range lastCtl {
		lastCtl[i] = -1
	}
	seen := make(map[uint16]bool)
	require.NoError(t, client.SetReadDeadline(time.Now().Add(30*time.Second)))
	for range producers * perProducer {
		p := readPub(t, r)
		require.False(t, seen[p.ID], "packet %d delivered twice", p.ID)
		seen[p.ID] = true
		n := int(p.ID) - 1
		prod, seq := n/perProducer, n%perProducer
		track := last
		if seq%3 == 0 {
			track = lastCtl
		}
		require.Greater(t, seq, track[prod], "producer %d reordered", prod)
		track[prod] = seq
	}
	wg.Wait()
	require.Eventually(t, func() bool { return !c.senderRunning.Load() }, time.Second, time.Millisecond)
	dataPer := 0
	for i := range perProducer {
		if i%3 != 0 {
			dataPer++
		}
	}
	assert.Equal(t, int64(producers*dataPer), sent.Load(), "onSent count")
}

// TestSendLoopCloseRaceNoLeak races writers against Close on many connections
// and checks each socket closes and no send loop is left behind.
func TestSendLoopCloseRaceNoLeak(t *testing.T) {
	before := runtime.NumGoroutine()
	for iter := range 300 {
		server, client := net.Pipe()
		go io.Copy(io.Discard, client) //nolint:errcheck // drains until the pipe closes
		c := NewConnectionWithVersion(server, 2, false, ProtocolV3).(*connection)

		var wg sync.WaitGroup
		for p := range 4 {
			wg.Go(func() {
				for i := range 20 {
					var err error
					if (p+i)%2 == 0 {
						err = c.WriteDataPacket(pub(uint16(i+1)), nil)
					} else {
						err = c.WritePacket(pub(uint16(i + 1)))
					}
					if err != nil {
						if !errors.Is(err, net.ErrClosed) {
							t.Errorf("iter %d: %v", iter, err)
						}
						return
					}
				}
			})
		}
		if iter%2 == 0 {
			time.Sleep(time.Duration(iter%7) * 100 * time.Microsecond)
		}
		require.NoError(t, c.Close())
		wg.Wait()
		select {
		case <-c.socketClosed:
		case <-time.After(closeDrainTimeout + 2*time.Second):
			t.Fatalf("iter %d: socket not closed", iter)
		}
		client.Close()
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= before+2 }, 5*time.Second, 10*time.Millisecond,
		"goroutines: before %d, now %d", before, runtime.NumGoroutine())
}
