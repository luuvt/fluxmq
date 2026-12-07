// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"fmt"
	"strings"
	"testing"

	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
)

func TestPacketAttrsHideSecrets(t *testing.T) {
	for _, pkt := range []packets.ControlPacket{
		&v3.Connect{FixedHeader: packets.FixedHeader{PacketType: packets.ConnectType}, ClientID: "id", Username: "u", Password: []byte("pw-secret")},
		&v5.Connect{FixedHeader: packets.FixedHeader{PacketType: packets.ConnectType}, ClientID: "id", Password: []byte("pw-secret")},
		&v3.Publish{FixedHeader: packets.FixedHeader{PacketType: packets.PublishType, QoS: 1}, TopicName: "t", ID: 7, Payload: []byte("pw-secret")},
		&v5.Publish{FixedHeader: packets.FixedHeader{PacketType: packets.PublishType}, TopicName: "t", Payload: []byte("pw-secret")},
	} {
		s := fmt.Sprint(PacketAttrs(pkt)...)
		if strings.Contains(s, "pw-secret") {
			t.Fatalf("%T leaked a secret: %s", pkt, s)
		}
	}
	got := fmt.Sprint(PacketAttrs(&v3.PubAck{FixedHeader: packets.FixedHeader{PacketType: packets.PubAckType}, ID: 9})...)
	if !strings.Contains(got, "packet_id9") {
		t.Fatalf("PUBACK attrs %q lack its packet id", got)
	}
}
