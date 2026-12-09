// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	amqpbroker "github.com/absmach/fluxmq/amqp/broker"
	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/mqtt/broker"
	"github.com/absmach/fluxmq/queue/consumer"
	logstore "github.com/absmach/fluxmq/queue/storage/memory/log"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type overloaded bool

func (o overloaded) Overloaded() bool { return bool(o) }

func TestCollectorQueueLag(t *testing.T) {
	ctx := context.Background()
	s := logstore.New()
	require.NoError(t, s.CreateQueue(ctx, types.DefaultQueueConfig("events", "$queue/events/#")))
	for range 10 {
		_, err := s.Append(ctx, "events", message.New("$queue/events/x", []byte("p")))
		require.NoError(t, err)
	}

	g := types.NewConsumerGroupState("events", "writers", "#")
	g.SetCursor(7, 4)
	g.AddPending("c1", &types.PendingEntry{Offset: 4, ConsumerID: "c1"})
	g.AddPending("c1", &types.PendingEntry{Offset: 5, ConsumerID: "c1"})
	g.SetConsumer("c1", &types.ConsumerInfo{ID: "c1"})
	require.NoError(t, s.CreateConsumerGroup(ctx, g))

	b := broker.NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() })
	b.SetOverloadGuard(overloaded(true))
	c := NewCollector(b, s, s, nil)

	want := `
# HELP fluxmq_group_lag Messages from the group's oldest unacknowledged offset to the queue tail.
# TYPE fluxmq_group_lag gauge
fluxmq_group_lag{group="writers",queue="events"} 6
# HELP fluxmq_group_pending Messages delivered to the group and not yet acknowledged.
# TYPE fluxmq_group_pending gauge
fluxmq_group_pending{group="writers",queue="events"} 2
# HELP fluxmq_group_consumers Consumers registered in the group.
# TYPE fluxmq_group_consumers gauge
fluxmq_group_consumers{group="writers",queue="events"} 1
# HELP fluxmq_queue_tail_offset Next offset to be written to the queue log.
# TYPE fluxmq_queue_tail_offset gauge
fluxmq_queue_tail_offset{queue="events"} 10
# HELP fluxmq_memory_overloaded 1 while new connections are refused above the memory high watermark.
# TYPE fluxmq_memory_overloaded gauge
fluxmq_memory_overloaded 1
`
	require.NoError(t, testutil.CollectAndCompare(c, strings.NewReader(want),
		"fluxmq_group_lag", "fluxmq_group_pending", "fluxmq_group_consumers",
		"fluxmq_queue_tail_offset", "fluxmq_memory_overloaded"))
}

func TestCollectorWithoutQueues(t *testing.T) {
	b := broker.NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() })
	c := NewCollector(b, nil, nil, nil)
	require.Positive(t, testutil.CollectAndCount(c, "fluxmq_mqtt_connections"))
	require.Zero(t, testutil.CollectAndCount(c, "fluxmq_group_lag"))
}

func TestHandlerServesRuntimeAndBroker(t *testing.T) {
	b := broker.NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() })
	srv := httptest.NewServer(Handler(NewCollector(b, nil, nil, nil)))
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	for _, name := range []string{"fluxmq_mqtt_connections ", "go_goroutines ", "process_resident_memory_bytes "} {
		require.Contains(t, string(body), name)
	}
}

func TestPprofMux(t *testing.T) {
	srv := httptest.NewServer(pprofMux())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/debug/pprof/heap?debug=1")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

type fixedConsumerMetrics consumer.Metrics

func (f fixedConsumerMetrics) GetMetrics() consumer.Metrics { return consumer.Metrics(f) }

func TestCollectorConsumerAndAMQP(t *testing.T) {
	b := broker.NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() })
	amqp := amqpbroker.New(nil, nil)
	t.Cleanup(func() { amqp.Close() })

	c := NewCollector(b, nil, nil, nil).WithAMQP(amqp).WithConsumerMetrics(fixedConsumerMetrics{
		NackCount: 3, DLQCount: 2, PoisonPending: 1, PoisonPendingNoDestination: 4,
	})

	want := `
# HELP fluxmq_amqp_unacked AMQP 0.9.1 deliveries awaiting basic.ack, all channels.
# TYPE fluxmq_amqp_unacked gauge
fluxmq_amqp_unacked 0
# HELP fluxmq_queue_poison_pending Entries past max delivery count waiting for dead-lettering.
# TYPE fluxmq_queue_poison_pending gauge
fluxmq_queue_poison_pending{destination="dlq"} 0
fluxmq_queue_poison_pending{destination="none"} 4
`
	require.NoError(t, testutil.CollectAndCompare(c, strings.NewReader(want),
		"fluxmq_amqp_unacked", "fluxmq_queue_poison_pending"))
	require.Equal(t, 7, testutil.CollectAndCount(c, "fluxmq_queue_operations_total"))
}

type fakeCluster []cluster.NodeInfo

func (f fakeCluster) Nodes() []cluster.NodeInfo { return f }

type fakeRaft map[string]map[string]string

func (f fakeRaft) RaftStats() map[string]map[string]string { return f }

func TestCollectorClusterAndRaft(t *testing.T) {
	b := broker.NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() })

	c := NewCollector(b, nil, nil, nil).WithCluster(
		fakeCluster{{ID: "node1", Healthy: true, Leader: true}, {ID: "node2", Healthy: true}, {ID: "node3"}},
		fakeRaft{"default": {
			"state": "Follower", "term": "7", "commit_index": "120", "applied_index": "118",
			"fsm_pending": "2", "num_peers": "2", "last_contact": "250ms",
		}},
	)

	want := `
# HELP fluxmq_cluster_nodes Cluster members seen from this node, by health.
# TYPE fluxmq_cluster_nodes gauge
fluxmq_cluster_nodes{healthy="false"} 1
fluxmq_cluster_nodes{healthy="true"} 2
# HELP fluxmq_cluster_etcd_leader 1 while this node leads the etcd cluster.
# TYPE fluxmq_cluster_etcd_leader gauge
fluxmq_cluster_etcd_leader 1
# HELP fluxmq_raft_leader 1 while this node leads the raft group.
# TYPE fluxmq_raft_leader gauge
fluxmq_raft_leader{group="default"} 0
# HELP fluxmq_raft_fsm_pending Committed entries waiting to be applied.
# TYPE fluxmq_raft_fsm_pending gauge
fluxmq_raft_fsm_pending{group="default"} 2
# HELP fluxmq_raft_last_contact_seconds Seconds since a follower last heard from the leader; 0 on the leader.
# TYPE fluxmq_raft_last_contact_seconds gauge
fluxmq_raft_last_contact_seconds{group="default"} 0.25
`
	require.NoError(t, testutil.CollectAndCompare(c, strings.NewReader(want),
		"fluxmq_cluster_nodes", "fluxmq_cluster_etcd_leader", "fluxmq_raft_leader", "fluxmq_raft_fsm_pending", "fluxmq_raft_last_contact_seconds"))
	require.Equal(t, 4, testutil.CollectAndCount(c, "fluxmq_raft_state"))
}

func TestLastContactSeconds(t *testing.T) {
	for in, want := range map[string]float64{"0": 0, "1.5s": 1.5, "12ms": 0.012} {
		got, ok := lastContactSeconds(in)
		require.True(t, ok, in)
		require.InDelta(t, want, got, 1e-9, in)
	}
	_, ok := lastContactSeconds("never")
	require.False(t, ok)
}

func TestCollectorMQTTOverflowSeries(t *testing.T) {
	b := broker.NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() })
	c := NewCollector(b, nil, nil, nil)
	require.Equal(t, 2, testutil.CollectAndCount(c, "fluxmq_mqtt_slow_consumer_disconnects_total"))
	require.Equal(t, 2, testutil.CollectAndCount(c, "fluxmq_mqtt_offline_overflow_total"))
	require.Equal(t, 1, testutil.CollectAndCount(c, "fluxmq_mqtt_qos_dropped_total"))
}

type fakeEtcdCluster struct{ fakeCluster }

func (fakeEtcdCluster) EtcdStats() cluster.EtcdStats {
	b := make([]uint64, len(cluster.EtcdLatencyBuckets))
	for i := range b {
		b[i] = 3
	}
	b[0] = 1
	return cluster.EtcdStats{
		Methods:     []cluster.EtcdMethodStats{{Method: "KV/Txn", Count: 4, Errors: 1, Sum: 6.5, Buckets: b}},
		KVInflight:  2,
		KVWaitTotal: 0.25,
	}
}

func TestCollectorEtcd(t *testing.T) {
	c := NewCollector(nil, nil, nil, nil).WithCluster(fakeEtcdCluster{fakeCluster{{ID: "n1", Healthy: true}}}, nil)
	want := `
# HELP fluxmq_etcd_kv_inflight etcd KV calls from this node in flight.
# TYPE fluxmq_etcd_kv_inflight gauge
fluxmq_etcd_kv_inflight 2
# HELP fluxmq_etcd_kv_wait_seconds_total Seconds etcd KV calls waited for one of the node's in-flight slots.
# TYPE fluxmq_etcd_kv_wait_seconds_total counter
fluxmq_etcd_kv_wait_seconds_total 0.25
# HELP fluxmq_etcd_request_errors_total etcd client unary calls that returned an error, by method.
# TYPE fluxmq_etcd_request_errors_total counter
fluxmq_etcd_request_errors_total{method="KV/Txn"} 1
`
	require.NoError(t, testutil.CollectAndCompare(c, strings.NewReader(want),
		"fluxmq_etcd_kv_inflight", "fluxmq_etcd_kv_wait_seconds_total", "fluxmq_etcd_request_errors_total"))
	require.Equal(t, 1, testutil.CollectAndCount(c, "fluxmq_etcd_request_duration_seconds"))
	// A cluster without etcd stats emits none.
	plain := NewCollector(nil, nil, nil, nil).WithCluster(fakeCluster{{ID: "n1"}}, nil)
	require.Zero(t, testutil.CollectAndCount(plain, "fluxmq_etcd_kv_inflight"))
}
