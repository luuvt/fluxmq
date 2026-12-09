// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"math"
	"time"

	"github.com/absmach/fluxmq/cluster"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
	"github.com/absmach/fluxmq/mqtt/session"
)

// LoadReporter publishes this node's MQTT load and reads every node's.
type LoadReporter interface {
	NodeID() string
	PublishLoad(ctx context.Context, conns int) error
	NodeLoads() []cluster.NodeLoad
}

// RebalanceConfig mirrors config.RebalanceConfig.
type RebalanceConfig struct {
	Interval         time.Duration
	Tolerance        float64
	Rate             int
	MaxPerRound      int
	MinConnectionAge time.Duration
}

// RunRebalancer reports this node's load every interval and sheds clients
// while it holds well above the cluster average. It returns when ctx is done.
//
// Peer counts are up to an interval old while this node's is live, so during
// a burst of connects a single round can see an imbalance that is not there.
// A round therefore sheds only when the previous round saw imbalance too, and
// a shed disarms it, so the next one waits for two rounds of fresh reports.
func (b *Broker) RunRebalancer(ctx context.Context, lr LoadReporter, cfg RebalanceConfig) {
	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()
	armed := false
	for {
		if !b.shuttingDown.Load() {
			var shed bool
			armed, shed = b.rebalanceRound(ctx, lr, cfg, armed)
			if shed {
				ticker.Reset(cfg.Interval) // drop the tick that fired while shedding
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// rebalanceRound reports load and sheds if armed. It returns whether the next
// round is armed and whether this one shed.
func (b *Broker) rebalanceRound(ctx context.Context, lr LoadReporter, cfg RebalanceConfig, armed bool) (bool, bool) {
	own := b.connectedSessionCount()
	if err := lr.PublishLoad(ctx, own); err != nil {
		b.telemetry.logger.Debug("rebalance: publish load failed", "error", err)
		return false, false
	}
	n, avg := planShed(lr.NodeID(), own, lr.NodeLoads(), time.Now(), cfg)
	if n == 0 || !armed {
		return n > 0, false
	}
	b.telemetry.logger.Info("rebalance_shed", "connections", own, "average", math.Round(avg), "shed", n)
	b.shedClients(ctx, n, cfg)
	return false, true
}

// planShed returns how many clients this node should move and the cluster
// average. It acts only on a full, fresh, healthy view of the cluster, and
// only while another node sits below the average, so clients are moved
// towards a node that can take them rather than between equally busy ones.
func planShed(self string, own int, loads []cluster.NodeLoad, now time.Time, cfg RebalanceConfig) (int, float64) {
	if len(loads) < 2 {
		return 0, 0
	}
	total, lowest, sawSelf := 0, math.MaxInt, false
	for _, l := range loads {
		conns := l.Conns
		if l.ID == self {
			conns, sawSelf = own, true
		} else if !l.Healthy || l.ReportedAt.IsZero() || now.Sub(l.ReportedAt) > 3*cfg.Interval {
			return 0, 0
		}
		total += conns
		if l.ID != self {
			lowest = min(lowest, conns)
		}
	}
	if !sawSelf {
		return 0, 0
	}
	avg := float64(total) / float64(len(loads))
	if float64(own) <= avg*(1+cfg.Tolerance) || float64(lowest) >= avg*(1-cfg.Tolerance) {
		return 0, avg
	}
	n := own - int(math.Ceil(avg))
	n = min(n, cfg.MaxPerRound, cfg.Rate*int(cfg.Interval/time.Second))
	return max(n, 0), avg
}

// shedClients disconnects up to n clients connected for at least
// MinConnectionAge, at most Rate per second. DISCONNECT 0x9C with a clean
// cause tells a v5 client to go elsewhere and keeps its Will unpublished.
func (b *Broker) shedClients(ctx context.Context, n int, cfg RebalanceConfig) {
	cutoff := time.Now().Add(-cfg.MinConnectionAge)
	victims := make([]*session.Session, 0, n)
	b.sessionsMap.ForEach(func(s *session.Session) {
		if len(victims) < n && s.IsConnected() && s.ConnectedAt().Before(cutoff) {
			victims = append(victims, s)
		}
	})

	ticker := time.NewTicker(time.Second / time.Duration(cfg.Rate))
	defer ticker.Stop()
	for _, s := range victims {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if b.shuttingDown.Load() {
			return
		}
		if err := s.DisconnectWithCause(session.DisconnectClean, v5.DisconnectUseAnotherServer); err == nil {
			b.telemetry.stats.IncrementRebalanceDisconnects()
		}
	}
}
