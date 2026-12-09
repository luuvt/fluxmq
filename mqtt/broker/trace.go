// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"errors"
	"sync"
	"time"

	core "github.com/absmach/fluxmq/mqtt"
	"github.com/absmach/fluxmq/mqtt/packets"
)

const (
	// MaxTraceDuration caps one trace so a forgotten one stops by itself.
	MaxTraceDuration = 30 * time.Minute
	// maxTraces bounds the clients traced at once; each traced packet is a log line.
	maxTraces = 16
)

var (
	ErrTraceClientID = errors.New("trace: client_id is required")
	ErrTraceDuration = errors.New("trace: duration must be positive")
	ErrTooManyTraces = errors.New("trace: too many clients traced")
)

type traceEntry struct {
	until time.Time
	timer *time.Timer
}

type traceRegistry struct {
	mu      sync.Mutex
	entries map[string]*traceEntry
}

// StartTrace logs every MQTT packet of clientID at INFO until d passes, capped
// at MaxTraceDuration. Starting it again for the same client extends it.
func (b *Broker) StartTrace(clientID string, d time.Duration) (time.Time, error) {
	if clientID == "" {
		return time.Time{}, ErrTraceClientID
	}
	if d <= 0 {
		return time.Time{}, ErrTraceDuration
	}
	d = min(d, MaxTraceDuration)

	r := &b.traces
	r.mu.Lock()
	old, exists := r.entries[clientID]
	if !exists && len(r.entries) >= maxTraces {
		r.mu.Unlock()
		return time.Time{}, ErrTooManyTraces
	}
	if exists {
		old.timer.Stop()
	}
	if r.entries == nil {
		r.entries = make(map[string]*traceEntry)
	}
	e := &traceEntry{until: time.Now().Add(d)}
	e.timer = time.AfterFunc(d, func() { b.endTrace(clientID, e) })
	r.entries[clientID] = e
	r.mu.Unlock()

	if s := b.Get(clientID); s != nil {
		if conn := s.Conn(); conn != nil {
			b.installTracer(clientID, conn)
		}
	}
	b.telemetry.logger.Info("mqtt_trace_started", "client_id", clientID, "until", e.until)
	return e.until, nil
}

// StopTrace ends a trace, reporting whether one was running.
func (b *Broker) StopTrace(clientID string) bool {
	r := &b.traces
	r.mu.Lock()
	e, ok := r.entries[clientID]
	r.mu.Unlock()
	if !ok {
		return false
	}
	e.timer.Stop()
	b.endTrace(clientID, e)
	return true
}

// Traces returns the traced clients and when each trace ends.
func (b *Broker) Traces() map[string]time.Time {
	r := &b.traces
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]time.Time, len(r.entries))
	for id, e := range r.entries {
		out[id] = e.until
	}
	return out
}

// endTrace removes e unless a newer trace replaced it, then detaches the tracer.
func (b *Broker) endTrace(clientID string, e *traceEntry) {
	r := &b.traces
	r.mu.Lock()
	if r.entries[clientID] != e {
		r.mu.Unlock()
		return
	}
	delete(r.entries, clientID)
	r.mu.Unlock()

	if s := b.Get(clientID); s != nil {
		if conn := s.Conn(); conn != nil {
			core.SetTracer(conn, nil)
			// A trace started meanwhile keeps its tracer.
			b.traceConnection(clientID, conn)
		}
	}
	b.telemetry.logger.Info("mqtt_trace_stopped", "client_id", clientID)
}

func (b *Broker) traced(clientID string) bool {
	r := &b.traces
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.entries[clientID]
	return ok
}

// traceConnection traces a new connection of a traced client.
func (b *Broker) traceConnection(clientID string, conn core.Connection) {
	if !b.traced(clientID) {
		return
	}
	b.installTracer(clientID, conn)
	// The trace may have ended between the check and the install.
	if !b.traced(clientID) {
		core.SetTracer(conn, nil)
	}
}

func (b *Broker) installTracer(clientID string, conn core.Connection) {
	logger := b.telemetry.logger.With("client_id", clientID)
	core.SetTracer(conn, func(inbound bool, pkt packets.ControlPacket) {
		dir := "out"
		if inbound {
			dir = "in"
		}
		logger.Info("mqtt_trace", append([]any{"dir", dir}, core.PacketAttrs(pkt)...)...)
	})
}
