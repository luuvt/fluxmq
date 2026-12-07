// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package memguard

import (
	"io"
	"log/slog"
	"testing"
)

func TestGuardHysteresis(t *testing.T) {
	var used uint64
	g := newGuard(1000, 0.8, 0.7, slog.New(slog.NewTextHandler(io.Discard, nil)), func() uint64 { return used })

	steps := []struct {
		used uint64
		want bool
	}{
		{500, false},
		{799, false},
		{800, true},  // reaches high
		{750, true},  // between low and high: stays overloaded
		{700, true},  // at low: still overloaded
		{699, false}, // below low
		{790, false}, // below high again: stays accepting
	}
	for i, s := range steps {
		used = s.used
		g.check()
		if got := g.Overloaded(); got != s.want {
			t.Fatalf("step %d used=%d: overloaded=%v, want %v", i, s.used, got, s.want)
		}
	}
}

func TestGuardDefaultLow(t *testing.T) {
	g := newGuard(1000, 0.8, 0, slog.Default(), func() uint64 { return 0 })
	if g.low != 700 {
		t.Fatalf("low = %d, want 700", g.low)
	}
}

func TestNilGuard(t *testing.T) {
	var g *Guard
	if g.Overloaded() {
		t.Fatal("nil guard must not be overloaded")
	}
	if New(0, 0, nil) != nil {
		t.Fatal("high 0 must disable the guard")
	}
}

func TestReadRuntime(t *testing.T) {
	if readRuntime() == 0 {
		t.Fatal("runtime memory sample is 0")
	}
}
