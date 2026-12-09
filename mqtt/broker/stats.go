// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"sync/atomic"
	"time"
)

// Stats tracks detailed broker statistics.
type Stats struct {
	ingress [ingressSourceCount]ingressCounter

	startTime time.Time

	// Connection stats
	totalConnections   atomic.Uint64
	currentConnections atomic.Uint64
	disconnections     atomic.Uint64

	// Message stats
	messagesReceived atomic.Uint64
	messagesSent     atomic.Uint64
	publishReceived  atomic.Uint64
	publishSent      atomic.Uint64

	// Byte stats
	bytesReceived atomic.Uint64
	bytesSent     atomic.Uint64

	// Subscription stats
	subscriptions   atomic.Uint64
	unsubscriptions atomic.Uint64

	// Retained message stats
	retainedMessages atomic.Uint64

	// Error stats
	protocolErrors atomic.Uint64
	authErrors     atomic.Uint64
	authzErrors    atomic.Uint64
	packetErrors   atomic.Uint64

	// Backpressure stats
	qos0Dropped             atomic.Uint64 // QoS 0 deliveries dropped on a full send queue
	slowConsumerDisconnects atomic.Uint64
	overloadRejects         atomic.Uint64 // CONNECTs refused above the memory high watermark
	pendingDeferred         atomic.Uint64 // QoS 1/2 deliveries parked in the pending queue, send quota exhausted
	qosDropped              atomic.Uint64 // QoS 1/2 deliveries dropped with both quota and pending queue full
	backpressureDisconnects atomic.Uint64 // backpressure-mode subscribers shed for not keeping up
	rebalanceDisconnects    atomic.Uint64 // clients moved to other nodes by the rebalancer
}

// NewStats creates a new Stats instance.
func NewStats() *Stats {
	return &Stats{
		startTime: time.Now(),
	}
}

func (s *Stats) IncrementConnections() {
	s.totalConnections.Add(1)
	s.currentConnections.Add(1)
}

func (s *Stats) DecrementConnections() {
	s.currentConnections.Add(^uint64(0))
	s.disconnections.Add(1)
}

func (s *Stats) GetTotalConnections() uint64 {
	return s.totalConnections.Load()
}

func (s *Stats) GetCurrentConnections() uint64 {
	return s.currentConnections.Load()
}

func (s *Stats) GetDisconnections() uint64 {
	return s.disconnections.Load()
}

func (s *Stats) IncrementMessagesReceived() {
	s.messagesReceived.Add(1)
}

func (s *Stats) IncrementMessagesSent() {
	s.messagesSent.Add(1)
}

func (s *Stats) IncrementPublishReceived() {
	s.publishReceived.Add(1)
	s.messagesReceived.Add(1)
}

func (s *Stats) IncrementPublishSent() {
	s.publishSent.Add(1)
	s.messagesSent.Add(1)
}

func (s *Stats) GetMessagesReceived() uint64 {
	return s.messagesReceived.Load()
}

func (s *Stats) GetMessagesSent() uint64 {
	return s.messagesSent.Load()
}

func (s *Stats) GetPublishReceived() uint64 {
	return s.publishReceived.Load()
}

func (s *Stats) GetPublishSent() uint64 {
	return s.publishSent.Load()
}

func (s *Stats) AddBytesReceived(n uint64) {
	s.bytesReceived.Add(n)
}

func (s *Stats) AddBytesSent(n uint64) {
	s.bytesSent.Add(n)
}

func (s *Stats) GetBytesReceived() uint64 {
	return s.bytesReceived.Load()
}

func (s *Stats) GetBytesSent() uint64 {
	return s.bytesSent.Load()
}

func (s *Stats) IncrementSubscriptions() {
	s.subscriptions.Add(1)
}

func (s *Stats) DecrementSubscriptions() {
	s.subscriptions.Add(^uint64(0))
	s.unsubscriptions.Add(1)
}

func (s *Stats) GetSubscriptions() uint64 {
	return s.subscriptions.Load()
}

func (s *Stats) GetRetainedMessages() uint64 {
	return s.retainedMessages.Load()
}

func (s *Stats) IncrementProtocolErrors() {
	s.protocolErrors.Add(1)
}

func (s *Stats) IncrementAuthErrors() {
	s.authErrors.Add(1)
}

func (s *Stats) IncrementAuthzErrors() {
	s.authzErrors.Add(1)
}

func (s *Stats) IncrementPacketErrors() {
	s.packetErrors.Add(1)
}

func (s *Stats) IncrementQoS0Dropped() {
	s.qos0Dropped.Add(1)
}

func (s *Stats) GetQoS0Dropped() uint64 {
	return s.qos0Dropped.Load()
}

func (s *Stats) IncrementSlowConsumerDisconnects() {
	s.slowConsumerDisconnects.Add(1)
}

func (s *Stats) GetSlowConsumerDisconnects() uint64 {
	return s.slowConsumerDisconnects.Load()
}

func (s *Stats) IncrementOverloadRejects() {
	s.overloadRejects.Add(1)
}

func (s *Stats) GetOverloadRejects() uint64 {
	return s.overloadRejects.Load()
}

func (s *Stats) IncrementPendingDeferred() { s.pendingDeferred.Add(1) }

func (s *Stats) GetPendingDeferred() uint64 { return s.pendingDeferred.Load() }

func (s *Stats) IncrementQoSDropped() { s.qosDropped.Add(1) }

func (s *Stats) GetQoSDropped() uint64 { return s.qosDropped.Load() }

func (s *Stats) IncrementBackpressureDisconnects() { s.backpressureDisconnects.Add(1) }

func (s *Stats) GetBackpressureDisconnects() uint64 { return s.backpressureDisconnects.Load() }

func (s *Stats) IncrementRebalanceDisconnects() { s.rebalanceDisconnects.Add(1) }

func (s *Stats) GetRebalanceDisconnects() uint64 { return s.rebalanceDisconnects.Load() }

func (s *Stats) GetProtocolErrors() uint64 {
	return s.protocolErrors.Load()
}

func (s *Stats) GetAuthErrors() uint64 {
	return s.authErrors.Load()
}

func (s *Stats) GetAuthzErrors() uint64 {
	return s.authzErrors.Load()
}

func (s *Stats) GetPacketErrors() uint64 {
	return s.packetErrors.Load()
}

func (s *Stats) GetUptime() time.Duration {
	return time.Since(s.startTime)
}
