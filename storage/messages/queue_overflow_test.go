// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package messages

import (
	"errors"
	"testing"
)

// Overflow counters are process-wide, so the test checks deltas.
func TestOfflineOverflowCounts(t *testing.T) {
	ev0, rej0 := OfflineOverflow()

	evict := NewMessageQueue(2, true)
	for _, tp := range []string{"a", "b", "c", "d"} {
		if err := evict.Enqueue(sized(tp, 1)); err != nil {
			t.Fatalf("evict enqueue %s: %v", tp, err)
		}
	}
	reject := NewMessageQueue(1, false)
	if err := reject.Enqueue(sized("a", 1)); err != nil {
		t.Fatal(err)
	}
	if err := reject.Enqueue(sized("b", 1)); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("want ErrQueueFull, got %v", err)
	}

	ev, rej := OfflineOverflow()
	if ev-ev0 < 2 || rej-rej0 < 1 {
		t.Fatalf("evicted +%d (want ≥2), rejected +%d (want ≥1)", ev-ev0, rej-rej0)
	}
}
