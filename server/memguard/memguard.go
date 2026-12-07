// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

// Package memguard flags the process as overloaded when Go runtime memory
// nears GOMEMLIMIT, so the broker can refuse new work instead of being OOM
// killed.
package memguard

import (
	"context"
	"log/slog"
	"math"
	"runtime/debug"
	"runtime/metrics"
	"sync/atomic"
	"time"
)

// DefaultInterval is how often memory is sampled.
const DefaultInterval = time.Second

const (
	metricTotal    = "/memory/classes/total:bytes"
	metricReleased = "/memory/classes/heap/released:bytes"
)

// Guard tracks memory against a high and low watermark with hysteresis.
type Guard struct {
	high, low uint64
	limit     uint64
	interval  time.Duration
	logger    *slog.Logger
	sample    func() uint64

	overloaded atomic.Bool
	lastBytes  atomic.Uint64
}

// New returns a guard for fractions of the runtime memory limit (GOMEMLIMIT).
// It returns nil when high is 0 or no memory limit is set, so callers can
// treat a nil guard as disabled. low 0 means high - 0.1.
func New(high, low float64, logger *slog.Logger) *Guard {
	if high <= 0 {
		return nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	limit := debug.SetMemoryLimit(-1)
	if limit <= 0 || limit == math.MaxInt64 {
		logger.Warn("memory watermark disabled: no GOMEMLIMIT set", "high", high)
		return nil
	}
	return newGuard(uint64(limit), high, low, logger, readRuntime)
}

func newGuard(limit uint64, high, low float64, logger *slog.Logger, sample func() uint64) *Guard {
	if low <= 0 {
		low = high - 0.1
	}
	return &Guard{
		high:     uint64(float64(limit) * high),
		low:      uint64(float64(limit) * low),
		limit:    limit,
		interval: DefaultInterval,
		logger:   logger,
		sample:   sample,
	}
}

// Overloaded reports whether memory is above the high watermark and has not yet
// fallen back below the low one. A nil guard is never overloaded.
func (g *Guard) Overloaded() bool {
	return g != nil && g.overloaded.Load()
}

// Run samples memory until ctx is done.
func (g *Guard) Run(ctx context.Context) {
	if g == nil {
		return
	}
	g.logger.Info("memory watermark enabled",
		"limit_bytes", g.limit, "high_bytes", g.high, "low_bytes", g.low)
	t := time.NewTicker(g.interval)
	defer t.Stop()
	g.check()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			g.check()
		}
	}
}

// check samples once and flips the state across the watermarks.
func (g *Guard) check() {
	used := g.sample()
	g.lastBytes.Store(used)
	switch {
	case !g.overloaded.Load() && used >= g.high:
		g.overloaded.Store(true)
		g.logger.Error("memory high watermark reached, refusing new connections",
			"used_bytes", used, "high_bytes", g.high, "limit_bytes", g.limit)
	case g.overloaded.Load() && used < g.low:
		g.overloaded.Store(false)
		g.logger.Info("memory back below low watermark, accepting connections",
			"used_bytes", used, "low_bytes", g.low)
	}
}

// readRuntime returns the memory GOMEMLIMIT counts: everything the runtime
// mapped minus heap returned to the OS.
func readRuntime() uint64 {
	s := []metrics.Sample{{Name: metricTotal}, {Name: metricReleased}}
	metrics.Read(s)
	total, released := s[0].Value.Uint64(), s[1].Value.Uint64()
	if released > total {
		return 0
	}
	return total - released
}
