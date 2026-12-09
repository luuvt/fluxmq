// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
)

// PacketTracer sees each packet a traced connection reads (inbound) or writes.
type PacketTracer func(inbound bool, pkt packets.ControlPacket)

// SetTracer installs t on conn, nil removes it; false if conn cannot be traced.
func SetTracer(conn any, t PacketTracer) bool {
	tc, ok := conn.(interface{ SetTracer(PacketTracer) })
	if ok {
		tc.SetTracer(t)
	}
	return ok
}

// SetTracer installs t, nil removes it.
func (c *connection) SetTracer(t PacketTracer) {
	if t == nil {
		c.tracer.Store(nil)
		return
	}
	c.tracer.Store(&t)
}

func (c *connection) trace(inbound bool, pkt packets.ControlPacket) {
	if t := c.tracer.Load(); t != nil {
		(*t)(inbound, pkt)
	}
}

// PacketAttrs summarises pkt as slog key/value pairs, never payloads or credentials.
func PacketAttrs(pkt packets.ControlPacket) []any {
	attrs := []any{"type", packets.PacketNames[pkt.Type()]}
	switch p := pkt.(type) {
	case *v3.Publish:
		attrs = append(attrs, "topic", p.TopicName, "packet_id", p.ID, "qos", p.QoS,
			"retain", p.Retain, "dup", p.Dup, "payload_bytes", len(p.Payload))
	case *v5.Publish:
		attrs = append(attrs, "topic", p.TopicName, "packet_id", p.ID, "qos", p.QoS,
			"retain", p.Retain, "dup", p.Dup, "payload_bytes", len(p.Payload))
	case *v3.Connect:
		attrs = append(attrs, "client_id", p.ClientID, "clean", p.CleanSession, "keep_alive", p.KeepAlive)
	case *v5.Connect:
		attrs = append(attrs, "client_id", p.ClientID, "clean", p.CleanStart, "keep_alive", p.KeepAlive)
	case packets.Detailer:
		if id := p.Details().ID; id != 0 {
			attrs = append(attrs, "packet_id", id)
		}
	}
	return attrs
}
