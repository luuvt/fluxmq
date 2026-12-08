// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package keylock

import (
	"hash/maphash"
	"sync"
)

// Exact provides mutual exclusion per key: two different keys never contend.
// A key's mutex exists only while the key is held or awaited, so memory follows
// the number of keys in use at once rather than the number ever seen. The zero
// value is ready to use and safe for concurrent use.
//
// Use it where a holder can wait on something slow, such as a remote call:
// with Sharded, that wait would also stall every key sharing the shard.
type Exact struct {
	seed   maphash.Seed
	seeded sync.Once
	tables [DefaultShards]exactTable
}

type exactTable struct {
	mu      sync.Mutex
	entries map[string]*exactEntry
}

type exactEntry struct {
	mu   sync.Mutex
	refs int // holders plus waiters; guarded by the table mutex
}

// ExactGuard is one key of an Exact. Lock and Unlock must be called on the same
// guard value, once each.
type ExactGuard struct {
	table *exactTable
	key   string
	entry *exactEntry
}

// Key resolves the guard for key.
func (x *Exact) Key(key string) ExactGuard {
	x.seeded.Do(func() { x.seed = maphash.MakeSeed() })
	return ExactGuard{table: &x.tables[maphash.String(x.seed, key)%DefaultShards], key: key}
}

// Lock acquires the key.
func (g *ExactGuard) Lock() {
	t := g.table
	t.mu.Lock()
	e := t.entries[g.key]
	if e == nil {
		if t.entries == nil {
			t.entries = make(map[string]*exactEntry)
		}
		e = &exactEntry{}
		t.entries[g.key] = e
	}
	e.refs++
	t.mu.Unlock()

	e.mu.Lock()
	g.entry = e
}

// Unlock releases the key.
func (g *ExactGuard) Unlock() {
	e := g.entry
	g.entry = nil
	e.mu.Unlock()

	t := g.table
	t.mu.Lock()
	e.refs--
	if e.refs == 0 {
		delete(t.entries, g.key)
	}
	t.mu.Unlock()
}

// held reports how many keys have an entry, for tests.
func (x *Exact) held() int {
	n := 0
	for i := range x.tables {
		t := &x.tables[i]
		t.mu.Lock()
		n += len(t.entries)
		t.mu.Unlock()
	}
	return n
}
