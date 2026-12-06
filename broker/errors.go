// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import "errors"

// ErrClientNotConnected is returned by protocol adapters when a queue delivery
// targets a client that no longer has a live connection.
var ErrClientNotConnected = errors.New("client not connected")

// IsErrClientNotConnected reports whether err means a queue delivery target is
// gone. Across the cluster RPC the signal is carried structurally (the
// client_not_connected proto field, re-wrapped into ErrClientNotConnected by
// the sender), so errors.Is matches it end to end.
func IsErrClientNotConnected(err error) bool {
	return errors.Is(err, ErrClientNotConnected)
}

// ErrConsumerBusy is returned when a live consumer cannot buffer more deliveries.
// The consumer stays registered; the message stays in the queue for a later attempt.
// Across the cluster RPC it is carried by the consumer_busy proto field.
var ErrConsumerBusy = errors.New("consumer busy")

// IsErrConsumerBusy reports whether err means the delivery target is alive but full.
func IsErrConsumerBusy(err error) bool {
	return errors.Is(err, ErrConsumerBusy)
}
