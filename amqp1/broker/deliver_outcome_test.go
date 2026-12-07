// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/absmach/fluxmq/amqp1/performatives"
	corebroker "github.com/absmach/fluxmq/broker"
	coremessage "github.com/absmach/fluxmq/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testContainer = "c1"

// newDeliverySession registers a connection with one sender link on address.
func newDeliverySession(t *testing.T, address string, credit, window uint32) (*Session, *Link) {
	t.Helper()
	s := newTestSession(t)
	s.initWindows(&performatives.Begin{IncomingWindow: window, OutgoingWindow: window})
	link := &Link{
		session:  s,
		isSender: true,
		address:  address,
		credit:   credit,
		pending:  make(map[uint32]*pendingDelivery),
		logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	s.links = map[uint32]*Link{0: link}
	c := s.conn
	c.containerID = testContainer
	c.sessions = map[uint16]*Session{0: s}
	c.broker.registerConnection(testContainer, c)
	return s, link
}

func deliver(s *Session, topic string) error {
	return s.conn.broker.DeliverToClient(context.Background(), corebroker.AMQP1ClientPrefix+testContainer,
		coremessage.New(topic, []byte("x")))
}

// A queue sender must learn that a message was not delivered (P0-2 A6): before,
// DeliverToClient returned nil whatever happened, so a stream cursor moved past it.
func TestDeliverToClientReportsOutcome(t *testing.T) {
	t.Run("sent", func(t *testing.T) {
		s, link := newDeliverySession(t, "t/#", 1, 10)
		require.NoError(t, deliver(s, "t/a"))
		assert.Zero(t, link.credit)
	})
	t.Run("no credit is busy", func(t *testing.T) {
		s, _ := newDeliverySession(t, "t/#", 0, 10)
		err := deliver(s, "t/a")
		assert.True(t, corebroker.IsErrConsumerBusy(err), "got %v", err)
		assert.False(t, corebroker.IsErrClientNotConnected(err))
	})
	t.Run("no link is not connected", func(t *testing.T) {
		s, _ := newDeliverySession(t, "other/#", 5, 10)
		err := deliver(s, "t/a")
		assert.True(t, corebroker.IsErrClientNotConnected(err), "got %v", err)
	})
}

// An exhausted session window refuses the transfer without consuming link credit.
func TestWindowExhaustionRefundsCredit(t *testing.T) {
	s, link := newDeliverySession(t, "t/#", 3, 0)
	err := deliver(s, "t/a")
	assert.True(t, corebroker.IsErrConsumerBusy(err), "got %v", err)
	assert.Equal(t, uint32(3), link.credit, "credit refunded")
	assert.Zero(t, link.deliveryCount, "delivery count rolled back")
}
