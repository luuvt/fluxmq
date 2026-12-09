// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package keylock

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExactSameKeyExcludes(t *testing.T) {
	var locks Exact
	var wg sync.WaitGroup
	count := 0
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				g := locks.Key("client")
				g.Lock()
				count++
				g.Unlock()
			}
		})
	}
	wg.Wait()
	assert.Equal(t, 8000, count)
	assert.Zero(t, locks.held())
}

// More keys than shards held at once: Sharded would deadlock here.
func TestExactHoldsManyKeysAtOnce(t *testing.T) {
	var locks Exact
	guards := make([]ExactGuard, 4*DefaultShards)
	done := make(chan struct{})
	go func() {
		for i := range guards {
			guards[i] = locks.Key(fmt.Sprintf("c-%d", i))
			guards[i].Lock()
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("distinct keys contended")
	}
	assert.Equal(t, len(guards), locks.held())
	for i := range guards {
		guards[i].Unlock()
	}
	assert.Zero(t, locks.held())
}

// A key held for a long time must not delay another key in the same table.
func TestExactSameTableKeysIndependent(t *testing.T) {
	var locks Exact
	a := locks.Key("a")
	var other string
	for i := 0; ; i++ {
		k := fmt.Sprintf("k-%d", i)
		if locks.Key(k).table == a.table {
			other = k
			break
		}
	}
	a.Lock()
	defer a.Unlock()

	done := make(chan struct{})
	go func() {
		b := locks.Key(other)
		b.Lock()
		b.Unlock()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("key in the same table waited for a held key")
	}
}

// The entry stays while a waiter needs it and goes once the last one leaves.
func TestExactEntryLifetime(t *testing.T) {
	var locks Exact
	g := locks.Key("x")
	g.Lock()

	acquired := make(chan struct{})
	release := make(chan struct{})
	go func() {
		w := locks.Key("x")
		w.Lock()
		close(acquired)
		<-release
		w.Unlock()
	}()
	require.Eventually(t, func() bool {
		g.table.mu.Lock()
		defer g.table.mu.Unlock()
		return g.table.entries["x"].refs == 2
	}, 5*time.Second, time.Millisecond)

	g.Unlock()
	<-acquired
	assert.Equal(t, 1, locks.held(), "entry must survive while the waiter holds it")
	close(release)
	require.Eventually(t, func() bool { return locks.held() == 0 }, 5*time.Second, time.Millisecond)
}
