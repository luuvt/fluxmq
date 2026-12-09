// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	"github.com/absmach/fluxmq/server/tcp"
	"github.com/stretchr/testify/require"
)

// lockedBuffer is a log sink shared by broker goroutines and the test.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// traceLines returns the mqtt_trace records logged so far.
func (l *lockedBuffer) traceLines(t *testing.T) []map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(l.buf.String()), "\n") {
		var rec map[string]any
		if json.Unmarshal([]byte(line), &rec) == nil && rec["msg"] == "mqtt_trace" {
			out = append(out, rec)
		}
	}
	return out
}

func TestTraceLogsClientPackets(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	var logs lockedBuffer
	b, addr := startBrokerWithLogger(t, tcp.Config{SendQueueSize: 64},
		slog.New(slog.NewJSONHandler(&logs, nil)))

	const topic = "tr/x"
	conn := rawSubscribe(t, addr, "traced", topic, 0)
	_ = rawSubscribe(t, addr, "other", topic, 0)

	_, err := b.StartTrace("traced", time.Minute)
	require.NoError(t, err)

	ping := func() {
		var buf bytes.Buffer
		require.NoError(t, (&v3.PingReq{FixedHeader: packets.FixedHeader{PacketType: packets.PingReqType}}).Pack(&buf))
		_, err := conn.Write(buf.Bytes())
		require.NoError(t, err)
	}
	ping()
	require.NoError(t, b.Publish(context.Background(), message.New(topic, []byte("secret-payload"))))

	has := func(dir, typ string) bool {
		for _, r := range logs.traceLines(t) {
			if r["dir"] == dir && r["type"] == typ {
				require.Equal(t, "traced", r["client_id"])
				return true
			}
		}
		return false
	}
	require.Eventually(t, func() bool { return has("in", "PINGREQ") && has("out", "PINGRESP") && has("out", "PUBLISH") },
		2*time.Second, 10*time.Millisecond)
	for _, r := range logs.traceLines(t) {
		if r["type"] == "PUBLISH" {
			require.Equal(t, topic, r["topic"])
			require.EqualValues(t, len("secret-payload"), r["payload_bytes"])
		}
	}
	logs.mu.Lock()
	require.NotContains(t, logs.buf.String(), "secret-payload")
	logs.mu.Unlock()

	require.True(t, b.StopTrace("traced"))
	n := len(logs.traceLines(t))
	ping()
	time.Sleep(200 * time.Millisecond)
	require.Len(t, logs.traceLines(t), n, "no trace after stop")
}
