// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"testing"
	"time"

	"github.com/absmach/fluxmq/cluster"
)

func TestPlanShed(t *testing.T) {
	now := time.Now()
	cfg := RebalanceConfig{Interval: 30 * time.Second, Tolerance: 0.2, Rate: 20, MaxPerRound: 300}
	fresh := now.Add(-10 * time.Second)
	loads := func(n2, n3 int) []cluster.NodeLoad {
		return []cluster.NodeLoad{
			{ID: "n1", Healthy: true, Conns: 0, ReportedAt: fresh},
			{ID: "n2", Healthy: true, Conns: n2, ReportedAt: fresh},
			{ID: "n3", Healthy: true, Conns: n3, ReportedAt: fresh},
		}
	}

	cases := []struct {
		name  string
		own   int
		loads []cluster.NodeLoad
		want  int
	}{
		{"restarted peer empty: shed to average, capped", 1500, loads(0, 1500), 300},
		{"within tolerance", 1100, loads(1000, 900), 0},
		{"no node underloaded", 1400, loads(1000, 1000), 0},
		{"stale peer report", 1500, func() []cluster.NodeLoad {
			l := loads(0, 1500)
			l[1].ReportedAt = now.Add(-2 * time.Minute)
			return l
		}(), 0},
		{"peer never reported", 1500, func() []cluster.NodeLoad { l := loads(0, 1500); l[2].ReportedAt = time.Time{}; return l }(), 0},
		{"unhealthy peer", 1500, func() []cluster.NodeLoad { l := loads(0, 1500); l[2].Healthy = false; return l }(), 0},
		{"single node", 1500, []cluster.NodeLoad{{ID: "n1", Healthy: true}}, 0},
		{"self missing from membership", 1500, []cluster.NodeLoad{{ID: "n2", Healthy: true, ReportedAt: fresh}, {ID: "n3", Healthy: true, ReportedAt: fresh}}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, _ := planShed("n1", tc.own, tc.loads, now, cfg); got != tc.want {
				t.Fatalf("planShed = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestPlanShedSmallGapAndRateCap(t *testing.T) {
	now := time.Now()
	fresh := now.Add(-time.Second)
	l := []cluster.NodeLoad{
		{ID: "n1", Healthy: true, ReportedAt: fresh},
		{ID: "n2", Healthy: true, Conns: 0, ReportedAt: fresh},
		{ID: "n3", Healthy: true, Conns: 150, ReportedAt: fresh},
	}
	// avg 100: shed 50 so this node lands on the average.
	if got, avg := planShed("n1", 150, l, now, RebalanceConfig{Interval: 30 * time.Second, Tolerance: 0.2, Rate: 20, MaxPerRound: 300}); got != 50 || avg != 100 {
		t.Fatalf("got %d avg %v, want 50 avg 100", got, avg)
	}
	// Rate 1/s over a 10s interval caps a round at 10.
	if got, _ := planShed("n1", 150, l, now, RebalanceConfig{Interval: 10 * time.Second, Tolerance: 0.2, Rate: 1, MaxPerRound: 300}); got != 10 {
		t.Fatalf("rate cap: got %d, want 10", got)
	}
}
