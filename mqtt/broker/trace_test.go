// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/absmach/fluxmq/storage/memory"
)

func TestTraceRegistry(t *testing.T) {
	b := NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() })

	if _, err := b.StartTrace("", time.Minute); !errors.Is(err, ErrTraceClientID) {
		t.Fatalf("empty id: %v", err)
	}
	if _, err := b.StartTrace("c", 0); !errors.Is(err, ErrTraceDuration) {
		t.Fatalf("zero duration: %v", err)
	}

	until, err := b.StartTrace("c", time.Hour)
	if err != nil || time.Until(until) > MaxTraceDuration {
		t.Fatalf("cap: until %v err %v", until, err)
	}
	extended, err := b.StartTrace("c", 20*time.Millisecond)
	if err != nil || !extended.Before(until) {
		t.Fatalf("restart should replace the window: %v %v", extended, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for b.traced("c") && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if b.traced("c") {
		t.Fatal("trace did not expire")
	}
	if b.StopTrace("c") {
		t.Fatal("stop after expiry reported a running trace")
	}

	for i := range maxTraces {
		if _, err := b.StartTrace("c"+strconv.Itoa(i), time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.StartTrace("one-more", time.Minute); !errors.Is(err, ErrTooManyTraces) {
		t.Fatalf("want ErrTooManyTraces, got %v", err)
	}
	if _, err := b.StartTrace("c0", time.Minute); err != nil {
		t.Fatalf("extending a traced client must not hit the cap: %v", err)
	}
	if !b.StopTrace("c0") || len(b.Traces()) != maxTraces-1 {
		t.Fatalf("stop: %d traces left", len(b.Traces()))
	}
}
