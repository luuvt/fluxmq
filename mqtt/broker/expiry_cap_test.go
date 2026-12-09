// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"io"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/absmach/fluxmq/config"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/require"
)

const testMaxExpiry = 3600

func newCappedBroker(t *testing.T) *Broker {
	t.Helper()
	cfg := config.Default().Session
	cfg.MaxExpiryInterval = testMaxExpiry
	b := NewBroker(memory.New(), nil, WithSessionConfig(cfg))
	t.Cleanup(func() { b.Close() })
	return b
}

// connectV5Expiry runs a v5 CONNECT asking for expiry and returns the CONNACK
// and a func that ends the connection with a DISCONNECT carrying disconnect.
func connectV5Expiry(t *testing.T, b *Broker, clientID string, expiry uint32) (*v5.ConnAck, func(disconnect *uint32)) {
	t.Helper()
	h := newV5Handler(b)
	connect := v5Connect(clientID, "", nil)
	connect.Properties = &v5.ConnectProperties{SessionExpiryInterval: &expiry}
	conn := newSyncConn()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		h.HandleConnect(context.Background(), conn, connect) //nolint:errcheck // ends with the DISCONNECT below
	}()
	<-conn.reading

	var ack *v5.ConnAck
	for _, p := range conn.writtenPackets() {
		if a, ok := p.(*v5.ConnAck); ok {
			ack = a
		}
	}
	require.NotNil(t, ack, "no CONNACK")
	require.Equal(t, byte(v5.ConnAckSuccess), ack.ReasonCode)

	return ack, func(disconnect *uint32) {
		s := b.sessionsMap.Get(clientID)
		require.NotNil(t, s)
		pkt := &v5.Disconnect{}
		if disconnect != nil {
			pkt.Properties = &v5.DisconnectProperties{SessionExpiryInterval: disconnect}
		}
		require.ErrorIs(t, h.HandleDisconnect(bindConn(s), pkt), io.EOF)
		wg.Wait()
	}
}

func TestMaxExpiryIntervalCapsV5Connect(t *testing.T) {
	b := newCappedBroker(t)
	const clientID = "expiry-cap"

	// A new session asking for "never expire" is capped and told so.
	ack, disconnect := connectV5Expiry(t, b, clientID, math.MaxUint32)
	require.NotNil(t, ack.Properties.SessionExpiryInterval, "capped interval must be in CONNACK")
	require.EqualValues(t, testMaxExpiry, *ack.Properties.SessionExpiryInterval)
	require.EqualValues(t, testMaxExpiry, b.sessionsMap.Get(clientID).Info().ExpiryInterval)

	// DISCONNECT cannot raise it past the cap either.
	huge := uint32(math.MaxUint32)
	disconnect(&huge)
	require.EqualValues(t, testMaxExpiry, b.sessionsMap.Get(clientID).Info().ExpiryInterval)

	// Continuing the session takes the attach path; it is capped there too.
	ack, disconnect = connectV5Expiry(t, b, clientID, math.MaxUint32-1)
	require.True(t, ack.SessionPresent)
	require.NotNil(t, ack.Properties.SessionExpiryInterval)
	require.EqualValues(t, testMaxExpiry, *ack.Properties.SessionExpiryInterval)
	require.EqualValues(t, testMaxExpiry, b.sessionsMap.Get(clientID).Info().ExpiryInterval)
	disconnect(nil)
}

func TestMaxExpiryIntervalLeavesSmallerValues(t *testing.T) {
	b := newCappedBroker(t)
	const clientID = "expiry-under-cap"

	ack, disconnect := connectV5Expiry(t, b, clientID, 120)
	require.Nil(t, ack.Properties.SessionExpiryInterval, "an uncapped interval is not echoed")
	require.EqualValues(t, 120, b.sessionsMap.Get(clientID).Info().ExpiryInterval)

	zero := uint32(0)
	disconnect(&zero)
	// The disconnect callback that removes the session runs on its own goroutine.
	require.Eventually(t, func() bool { return b.sessionsMap.Get(clientID) == nil },
		2*time.Second, 5*time.Millisecond, "zero expiry still ends the session")
}

func TestPersistentV3ExpiryCapped(t *testing.T) {
	cfg := &config.SessionConfig{MaxExpiryInterval: testMaxExpiry}
	require.EqualValues(t, testMaxExpiry, persistentV3Expiry(cfg))
	cfg.DefaultExpiryInterval = 60
	require.EqualValues(t, 60, persistentV3Expiry(cfg))
	require.EqualValues(t, uint32(math.MaxUint32), persistentV3Expiry(&config.SessionConfig{}))
	require.Zero(t, capExpiry(cfg, 0))
}
