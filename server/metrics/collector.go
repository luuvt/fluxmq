// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

// Package metrics serves broker state in the Prometheus text format. Values
// are read when scraped, so nothing on the message path is instrumented.
package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	amqpbroker "github.com/absmach/fluxmq/amqp/broker"
	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/mqtt/broker"
	"github.com/absmach/fluxmq/queue/consumer"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/absmach/fluxmq/storage/messages"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const namespace = "fluxmq"

// scrapeTimeout bounds the queue store reads of one scrape.
const scrapeTimeout = 5 * time.Second

// QueueReader is the part of the queue log store the collector reads.
type QueueReader interface {
	ListQueues(ctx context.Context) ([]types.QueueConfig, error)
	Head(ctx context.Context, queueName string) (uint64, error)
	Tail(ctx context.Context, queueName string) (uint64, error)
	Count(ctx context.Context, queueName string) (uint64, error)
}

// GroupLister is the part of the consumer group store the collector reads.
type GroupLister interface {
	ListConsumerGroups(ctx context.Context, queueName string) ([]*types.ConsumerGroup, error)
}

func desc(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc(prometheus.BuildFQName(namespace, "", name), help, labels, nil)
}

var (
	mqttConnections      = desc("mqtt_connections", "MQTT connections currently open.")
	mqttConnectionsTotal = desc("mqtt_connections_total", "MQTT connections accepted.")
	mqttDisconnections   = desc("mqtt_disconnections_total", "MQTT disconnections.")
	mqttSessions         = desc("mqtt_sessions", "MQTT sessions held, connected or not.")
	mqttSubscriptions    = desc("mqtt_subscriptions", "MQTT subscriptions.")
	mqttRetained         = desc("mqtt_retained_messages", "Retained messages.")
	mqttMessages         = desc("mqtt_messages_total", "MQTT packets by direction.", "direction")
	mqttPublishes        = desc("mqtt_publishes_total", "MQTT PUBLISH packets by direction.", "direction")
	mqttBytes            = desc("mqtt_bytes_total", "MQTT payload bytes by direction.", "direction")
	mqttErrors           = desc("mqtt_errors_total", "MQTT errors by type.", "type")
	mqttQoS0Dropped      = desc("mqtt_qos0_dropped_total", "QoS 0 deliveries dropped on a full send queue.")
	mqttSlowConsumer     = desc("mqtt_slow_consumer_disconnects_total", "Clients disconnected for not reading: send_queue (session.slow_consumer_timeout) or inflight (backpressure mode).", "reason")
	mqttQoSDropped       = desc("mqtt_qos_dropped_total", "QoS 1/2 deliveries dropped with the send quota and pending queue both full.")
	mqttPendingDeferred  = desc("mqtt_pending_deferred_total", "QoS 1/2 deliveries parked in the pending queue, send quota or inflight full.")
	mqttOfflineOverflow  = desc("mqtt_offline_overflow_total", "Offline queue overflow: evicted (oldest dropped) or rejected (new refused).", "action")
	mqttOverloadRejects  = desc("mqtt_overload_rejects_total", "CONNECTs refused above the memory high watermark.")
	mqttRebalanced       = desc("mqtt_rebalance_disconnects_total", "Clients sent to another node by the connection rebalancer.")
	memoryOverloaded     = desc("memory_overloaded", "1 while new connections are refused above the memory high watermark.")

	queueHead      = desc("queue_head_offset", "Oldest offset still stored in the queue log.", "queue")
	queueTail      = desc("queue_tail_offset", "Next offset to be written to the queue log.", "queue")
	queueMessages  = desc("queue_messages", "Messages stored in the queue log.", "queue")
	groupLag       = desc("group_lag", "Messages from the group's oldest unacknowledged offset to the queue tail.", "queue", "group")
	groupCommitted = desc("group_committed_offset", "Oldest unacknowledged offset of the consumer group.", "queue", "group")
	groupPending   = desc("group_pending", "Messages delivered to the group and not yet acknowledged.", "queue", "group")
	groupConsumers = desc("group_consumers", "Consumers registered in the group.", "queue", "group")
	scrapeErrors   = desc("scrape_errors", "Errors reading broker state in this scrape.", "source")

	amqpConnections      = desc("amqp_connections", "AMQP 0.9.1 connections currently open.")
	amqpConnectionsTotal = desc("amqp_connections_total", "AMQP 0.9.1 connections accepted.")
	amqpChannels         = desc("amqp_channels", "AMQP 0.9.1 channels currently open.")
	amqpConsumers        = desc("amqp_consumers", "AMQP 0.9.1 consumers currently registered.")
	amqpMessages         = desc("amqp_messages_total", "AMQP 0.9.1 messages by direction.", "direction")
	amqpBytes            = desc("amqp_bytes_total", "AMQP 0.9.1 payload bytes by direction.", "direction")
	amqpUnacked          = desc("amqp_unacked", "AMQP 0.9.1 deliveries awaiting basic.ack, all channels.")
	amqpPending          = desc("amqp_pending", "AMQP 0.9.1 deliveries held back by prefetch or channel.flow, all channels.")
	amqpPendingBytes     = desc("amqp_pending_bytes", "Bytes held by AMQP 0.9.1 pending deliveries.")
	amqpUnackedTimeouts  = desc("amqp_unacked_timeouts_total", "AMQP 0.9.1 channels closed for an overdue acknowledgement.")

	queueOps       = desc("queue_operations_total", "Consumer group operations, by kind.", "op")
	queuePoison    = desc("queue_poison_pending", "Entries past max delivery count waiting for dead-lettering.", "destination")
	queuePELHigh   = desc("queue_pel_high_water", "Largest pending entry list seen.")
	queueCaptureKO = desc("queue_capture_errors_total", "Publishes that failed to reach a matching queue, by kind.", "kind")

	clusterNodes     = desc("cluster_nodes", "Cluster members seen from this node, by health.", "healthy")
	clusterLeader    = desc("cluster_etcd_leader", "1 while this node leads the etcd cluster.")
	raftLeader       = desc("raft_leader", "1 while this node leads the raft group.", "group")
	raftState        = desc("raft_state", "Raft state of this node, 1 for the current one.", "group", "state")
	raftTerm         = desc("raft_term", "Current raft term.", "group")
	raftCommitIndex  = desc("raft_commit_index", "Highest log index known committed.", "group")
	raftAppliedIndex = desc("raft_applied_index", "Highest log index applied to the FSM.", "group")
	raftFSMPending   = desc("raft_fsm_pending", "Committed entries waiting to be applied.", "group")
	raftLastContact  = desc("raft_last_contact_seconds", "Seconds since a follower last heard from the leader; 0 on the leader.", "group")
	raftPeers        = desc("raft_peers", "Other voters in the raft group.", "group")

	etcdRequestSeconds = desc("etcd_request_duration_seconds", "etcd client unary calls from this node, by method; excludes the wait for a KV slot.", "method")
	etcdRequestErrors  = desc("etcd_request_errors_total", "etcd client unary calls that returned an error, by method.", "method")
	etcdKVInflight     = desc("etcd_kv_inflight", "etcd KV calls from this node in flight.")
	etcdKVWait         = desc("etcd_kv_wait_seconds_total", "Seconds etcd KV calls waited for one of the node's in-flight slots.")
)

// EtcdStatser is implemented by clusters backed by etcd.
type EtcdStatser interface {
	EtcdStats() cluster.EtcdStats
}

// ClusterInfo is the part of the cluster the collector reads.
type ClusterInfo interface {
	Nodes() []cluster.NodeInfo
}

// RaftStatser returns raft library statistics per group.
type RaftStatser interface {
	RaftStats() map[string]map[string]string
}

// ConsumerMetrics is the queue manager's consumer statistics.
type ConsumerMetrics interface {
	GetMetrics() consumer.Metrics
}

// Collector reads broker and queue state on each scrape.
type Collector struct {
	broker    *broker.Broker
	amqp      *amqpbroker.Broker
	consumers ConsumerMetrics
	cluster   ClusterInfo
	raft      RaftStatser
	queues    QueueReader
	groups    GroupLister
	logger    *slog.Logger
}

// NewCollector returns a collector for b and, when not nil, the queue log and
// its consumer groups.
func NewCollector(b *broker.Broker, queues QueueReader, groups GroupLister, logger *slog.Logger) *Collector {
	if logger == nil {
		logger = slog.Default()
	}
	return &Collector{broker: b, queues: queues, groups: groups, logger: logger}
}

// WithAMQP adds AMQP 0.9.1 connection and delivery backlog metrics.
func (c *Collector) WithAMQP(b *amqpbroker.Broker) *Collector {
	c.amqp = b
	return c
}

// WithConsumerMetrics adds the queue manager's consumer group statistics.
func (c *Collector) WithConsumerMetrics(m ConsumerMetrics) *Collector {
	c.consumers = m
	return c
}

// WithCluster adds etcd membership and raft group state; either may be nil.
func (c *Collector) WithCluster(cl ClusterInfo, raft RaftStatser) *Collector {
	c.cluster, c.raft = cl, raft
	return c
}

// Describe implements prometheus.Collector.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		mqttConnections, mqttConnectionsTotal, mqttDisconnections, mqttSessions, mqttSubscriptions,
		mqttRetained, mqttMessages, mqttPublishes, mqttBytes, mqttErrors, mqttQoS0Dropped,
		mqttSlowConsumer, mqttQoSDropped, mqttPendingDeferred, mqttOfflineOverflow,
		mqttOverloadRejects, mqttRebalanced, memoryOverloaded,
		queueHead, queueTail, queueMessages, groupLag, groupCommitted, groupPending, groupConsumers,
		scrapeErrors,
		amqpConnections, amqpConnectionsTotal, amqpChannels, amqpConsumers, amqpMessages, amqpBytes,
		amqpUnacked, amqpPending, amqpPendingBytes, amqpUnackedTimeouts,
		queueOps, queuePoison, queuePELHigh, queueCaptureKO,
		clusterNodes, clusterLeader, raftLeader, raftState, raftTerm, raftCommitIndex,
		raftAppliedIndex, raftFSMPending, raftLastContact, raftPeers,
		etcdRequestSeconds, etcdRequestErrors, etcdKVInflight, etcdKVWait,
	} {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	if c.broker != nil {
		c.collectMQTT(ch)
	}
	if c.amqp != nil {
		c.collectAMQP(ch)
	}
	if c.queues != nil {
		c.collectQueues(ch)
	}
	if c.consumers != nil {
		c.collectConsumers(ch)
	}
	if c.cluster != nil {
		c.collectCluster(ch)
	}
	if c.raft != nil {
		c.collectRaft(ch)
	}
}

func (c *Collector) collectCluster(ch chan<- prometheus.Metric) {
	healthy, unhealthy, leader := 0, 0, false
	for _, n := range c.cluster.Nodes() {
		if n.Healthy {
			healthy++
		} else {
			unhealthy++
		}
		leader = leader || n.Leader // Nodes sets Leader only on this node's entry
	}
	gauge(ch, clusterNodes, float64(healthy), "true")
	gauge(ch, clusterNodes, float64(unhealthy), "false")
	gauge(ch, clusterLeader, boolGauge(leader))

	if es, ok := c.cluster.(EtcdStatser); ok {
		collectEtcd(ch, es.EtcdStats())
	}
}

func collectEtcd(ch chan<- prometheus.Metric, s cluster.EtcdStats) {
	for _, m := range s.Methods {
		buckets := make(map[float64]uint64, len(m.Buckets))
		for i, ub := range cluster.EtcdLatencyBuckets {
			buckets[ub] = m.Buckets[i]
		}
		ch <- prometheus.MustNewConstHistogram(etcdRequestSeconds, m.Count, m.Sum, buckets, m.Method)
		counter(ch, etcdRequestErrors, m.Errors, m.Method)
	}
	gauge(ch, etcdKVInflight, float64(s.KVInflight))
	ch <- prometheus.MustNewConstMetric(etcdKVWait, prometheus.CounterValue, s.KVWaitTotal)
}

var raftStates = []string{"Leader", "Follower", "Candidate", "Shutdown"}

func (c *Collector) collectRaft(ch chan<- prometheus.Metric) {
	for group, st := range c.raft.RaftStats() {
		gauge(ch, raftLeader, boolGauge(st["state"] == "Leader"), group)
		for _, s := range raftStates {
			gauge(ch, raftState, boolGauge(st["state"] == s), group, s)
		}
		for key, d := range map[string]*prometheus.Desc{
			"term": raftTerm, "commit_index": raftCommitIndex, "applied_index": raftAppliedIndex,
			"fsm_pending": raftFSMPending, "num_peers": raftPeers,
		} {
			if v, err := strconv.ParseFloat(st[key], 64); err == nil {
				gauge(ch, d, v, group)
			}
		}
		if v, ok := lastContactSeconds(st["last_contact"]); ok {
			gauge(ch, raftLastContact, v, group)
		}
	}
}

// lastContactSeconds parses raft's last_contact: "0" on the leader, "never", or a duration.
func lastContactSeconds(s string) (float64, bool) {
	if s == "0" {
		return 0, true
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, false
	}
	return d.Seconds(), true
}

func boolGauge(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func (c *Collector) collectConsumers(ch chan<- prometheus.Metric) {
	m := c.consumers.GetMetrics()
	for op, n := range map[string]uint64{
		"claim": m.ClaimSuccesses, "steal": m.StealSuccesses, "ack": m.AckCount,
		"nack": m.NackCount, "reject": m.RejectCount, "dead_letter": m.DLQCount,
		"dead_letter_failure": m.DLQTransferFailures,
	} {
		counter(ch, queueOps, n, op)
	}
	withDLQ := uint64(0)
	if m.PoisonPending > m.PoisonPendingNoDestination {
		withDLQ = m.PoisonPending - m.PoisonPendingNoDestination
	}
	gauge(ch, queuePoison, float64(withDLQ), "dlq")
	gauge(ch, queuePoison, float64(m.PoisonPendingNoDestination), "none")
	gauge(ch, queuePELHigh, float64(m.PELHighWater))
	counter(ch, queueCaptureKO, m.CaptureFailures, "failed")
	counter(ch, queueCaptureKO, m.CaptureDropped, "dropped")
}

func (c *Collector) collectAMQP(ch chan<- prometheus.Metric) {
	s := c.amqp.GetStats()
	gauge(ch, amqpConnections, float64(s.GetCurrentConnections()))
	counter(ch, amqpConnectionsTotal, s.GetTotalConnections())
	gauge(ch, amqpChannels, float64(s.GetCurrentChannels()))
	gauge(ch, amqpConsumers, float64(s.GetConsumers()))
	counter(ch, amqpMessages, s.GetMessagesReceived(), "in")
	counter(ch, amqpMessages, s.GetMessagesSent(), "out")
	counter(ch, amqpBytes, s.GetBytesReceived(), "in")
	counter(ch, amqpBytes, s.GetBytesSent(), "out")
	bl := c.amqp.DeliveryBacklog()
	gauge(ch, amqpUnacked, float64(bl.Unacked))
	gauge(ch, amqpPending, float64(bl.Pending))
	gauge(ch, amqpPendingBytes, float64(bl.PendingBytes))
	counter(ch, amqpUnackedTimeouts, s.GetUnackedTimeouts())
}

func counter(ch chan<- prometheus.Metric, d *prometheus.Desc, v uint64, labels ...string) {
	ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, float64(v), labels...)
}

func gauge(ch chan<- prometheus.Metric, d *prometheus.Desc, v float64, labels ...string) {
	ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
}

func (c *Collector) collectMQTT(ch chan<- prometheus.Metric) {
	s := c.broker.Stats()
	gauge(ch, mqttConnections, float64(s.GetCurrentConnections()))
	counter(ch, mqttConnectionsTotal, s.GetTotalConnections())
	counter(ch, mqttDisconnections, s.GetDisconnections())
	gauge(ch, mqttSessions, float64(c.broker.SessionCount()))
	gauge(ch, mqttSubscriptions, float64(s.GetSubscriptions()))
	gauge(ch, mqttRetained, float64(s.GetRetainedMessages()))
	counter(ch, mqttMessages, s.GetMessagesReceived(), "in")
	counter(ch, mqttMessages, s.GetMessagesSent(), "out")
	counter(ch, mqttPublishes, s.GetPublishReceived(), "in")
	counter(ch, mqttPublishes, s.GetPublishSent(), "out")
	counter(ch, mqttBytes, s.GetBytesReceived(), "in")
	counter(ch, mqttBytes, s.GetBytesSent(), "out")
	counter(ch, mqttErrors, s.GetProtocolErrors(), "protocol")
	counter(ch, mqttErrors, s.GetAuthErrors(), "auth")
	counter(ch, mqttErrors, s.GetAuthzErrors(), "authz")
	counter(ch, mqttErrors, s.GetPacketErrors(), "packet")
	counter(ch, mqttQoS0Dropped, s.GetQoS0Dropped())
	counter(ch, mqttSlowConsumer, s.GetSlowConsumerDisconnects(), "send_queue")
	counter(ch, mqttSlowConsumer, s.GetBackpressureDisconnects(), "inflight")
	counter(ch, mqttQoSDropped, s.GetQoSDropped())
	counter(ch, mqttPendingDeferred, s.GetPendingDeferred())
	evicted, rejected := messages.OfflineOverflow()
	counter(ch, mqttOfflineOverflow, evicted, "evicted")
	counter(ch, mqttOfflineOverflow, rejected, "rejected")
	counter(ch, mqttOverloadRejects, s.GetOverloadRejects())
	counter(ch, mqttRebalanced, s.GetRebalanceDisconnects())
	gauge(ch, memoryOverloaded, boolGauge(c.broker.Overloaded()))
}

func (c *Collector) collectQueues(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), scrapeTimeout)
	defer cancel()

	qs, gs := c.queues, c.groups
	var queueErrs, groupErrs float64
	defer func() {
		gauge(ch, scrapeErrors, queueErrs, "queue")
		gauge(ch, scrapeErrors, groupErrs, "group")
	}()
	queues, err := qs.ListQueues(ctx)
	if err != nil {
		queueErrs++
		c.logger.Warn("metrics: list queues failed", "error", err)
		return
	}
	for _, q := range queues {
		head, errH := qs.Head(ctx, q.Name)
		tail, errT := qs.Tail(ctx, q.Name)
		count, errC := qs.Count(ctx, q.Name)
		if errH != nil || errT != nil || errC != nil {
			queueErrs++
			continue
		}
		gauge(ch, queueHead, float64(head), q.Name)
		gauge(ch, queueTail, float64(tail), q.Name)
		gauge(ch, queueMessages, float64(count), q.Name)

		if gs == nil {
			continue
		}
		groups, err := gs.ListConsumerGroups(ctx, q.Name)
		if err != nil {
			groupErrs++
			continue
		}
		for _, g := range groups {
			cur := g.CursorView()
			lag := uint64(0)
			if tail > cur.Committed {
				lag = tail - cur.Committed
			}
			gauge(ch, groupLag, float64(lag), q.Name, g.ID)
			gauge(ch, groupCommitted, float64(cur.Committed), q.Name, g.ID)
			gauge(ch, groupPending, float64(g.PendingCount()), q.Name, g.ID)
			gauge(ch, groupConsumers, float64(g.ConsumerCount()), q.Name, g.ID)
		}
	}
}

// Handler returns the /metrics handler for a registry holding c plus the Go
// runtime and process collectors.
func Handler(c *Collector) http.Handler {
	reg := prometheus.NewRegistry()
	reg.MustRegister(c,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		ErrorHandling:       promhttp.ContinueOnError,
		MaxRequestsInFlight: 2,
		Timeout:             8 * time.Second,
	})
}
