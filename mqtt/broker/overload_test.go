// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"

	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
	"github.com/absmach/fluxmq/storage/memory"
)

type fixedGuard bool

func (g fixedGuard) Overloaded() bool { return bool(g) }

func TestHandleConnectionRefusesWhenOverloaded(t *testing.T) {
	cases := []struct {
		name    string
		connect packets.ControlPacket
		check   func(t *testing.T, pkt packets.ControlPacket)
	}{
		{
			name: "v3",
			connect: &v3.Connect{
				FixedHeader:     packets.FixedHeader{PacketType: packets.ConnectType},
				ProtocolName:    protocolNameMQTT,
				ProtocolVersion: 4,
				ClientID:        "c3",
				CleanSession:    true,
			},
			check: func(t *testing.T, pkt packets.ControlPacket) {
				ack, ok := pkt.(*v3.ConnAck)
				if !ok || ack.ReturnCode != v3.ConnAckServerUnavailable {
					t.Fatalf("got %#v, want v3 CONNACK server unavailable", pkt)
				}
			},
		},
		{
			name: "v5",
			connect: &v5.Connect{
				FixedHeader:     packets.FixedHeader{PacketType: packets.ConnectType},
				ProtocolName:    protocolNameMQTT,
				ProtocolVersion: 5,
				ClientID:        "c5",
				CleanStart:      true,
			},
			check: func(t *testing.T, pkt packets.ControlPacket) {
				ack, ok := pkt.(*v5.ConnAck)
				if !ok || ack.ReasonCode != v5.ConnAckServerBusy {
					t.Fatalf("got %#v, want v5 CONNACK server busy", pkt)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBroker(memory.New(), nil)
			t.Cleanup(func() { b.Close() })
			b.SetOverloadGuard(fixedGuard(true))

			conn := &authzScriptedConnection{
				inbound: []packets.ControlPacket{tc.connect},
				closed:  make(chan struct{}),
			}
			HandleConnection(context.Background(), b, conn)

			if len(conn.packets) != 1 {
				t.Fatalf("wrote %d packets, want 1 CONNACK", len(conn.packets))
			}
			tc.check(t, conn.packets[0])
			select {
			case <-conn.closed:
			default:
				t.Fatal("connection not closed")
			}
			if got := b.telemetry.stats.GetOverloadRejects(); got != 1 {
				t.Fatalf("overload rejects = %d, want 1", got)
			}
			if b.sessionsMap.Count() != 0 {
				t.Fatal("refused CONNECT created a session")
			}
		})
	}
}
