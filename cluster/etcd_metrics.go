// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
)

// EtcdLatencyBuckets are the upper bounds, in seconds, of the etcd request histogram.
var EtcdLatencyBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}

// EtcdMethodStats is a snapshot of one etcd unary method's calls from this node.
type EtcdMethodStats struct {
	Method  string   // e.g. "KV/Range", "KV/Txn", "Lease/LeaseGrant"
	Count   uint64   // calls finished
	Errors  uint64   // calls that returned an error
	Sum     float64  // seconds spent in etcd, excluding the wait for a KV slot
	Buckets []uint64 // cumulative counts per EtcdLatencyBuckets bound
}

// EtcdStats is a snapshot of this node's etcd client calls.
type EtcdStats struct {
	Methods     []EtcdMethodStats
	KVInflight  int64   // KV calls in etcd now
	KVWaitTotal float64 // seconds KV calls waited for a slot
}

type etcdMethodCounters struct {
	count, errors atomic.Uint64
	sumNanos      atomic.Uint64
	buckets       []atomic.Uint64 // non-cumulative
}

// etcdStats counts unary etcd calls per method; streams (watch, keep-alive) are not seen here.
type etcdStats struct {
	mu        sync.RWMutex
	methods   map[string]*etcdMethodCounters
	inflight  atomic.Int64
	waitNanos atomic.Uint64
}

func newEtcdStats() *etcdStats {
	return &etcdStats{methods: make(map[string]*etcdMethodCounters)}
}

func (s *etcdStats) method(name string) *etcdMethodCounters {
	s.mu.RLock()
	m := s.methods[name]
	s.mu.RUnlock()
	if m != nil {
		return m
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if m = s.methods[name]; m == nil {
		m = &etcdMethodCounters{buckets: make([]atomic.Uint64, len(EtcdLatencyBuckets))}
		s.methods[name] = m
	}
	return m
}

func (s *etcdStats) observe(name string, d time.Duration, err error) {
	m := s.method(name)
	m.count.Add(1)
	if err != nil {
		m.errors.Add(1)
	}
	m.sumNanos.Add(uint64(d))
	secs := d.Seconds()
	for i, ub := range EtcdLatencyBuckets {
		if secs <= ub {
			m.buckets[i].Add(1)
			break
		}
	}
}

func (s *etcdStats) snapshot() EtcdStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := EtcdStats{
		Methods:     make([]EtcdMethodStats, 0, len(s.methods)),
		KVInflight:  s.inflight.Load(),
		KVWaitTotal: time.Duration(s.waitNanos.Load()).Seconds(),
	}
	for name, m := range s.methods {
		ms := EtcdMethodStats{Method: name, Errors: m.errors.Load(), Buckets: make([]uint64, len(m.buckets))}
		// Buckets before count: a call landing mid-snapshot leaves count >= the last bucket.
		var cum uint64
		for i := range m.buckets {
			cum += m.buckets[i].Load()
			ms.Buckets[i] = cum
		}
		ms.Sum = time.Duration(m.sumNanos.Load()).Seconds()
		ms.Count = max(m.count.Load(), cum)
		out.Methods = append(out.Methods, ms)
	}
	return out
}

// etcdMethodName shortens "/etcdserverpb.KV/Range" to "KV/Range".
func etcdMethodName(full string) string {
	return strings.TrimPrefix(full, "/etcdserverpb.")
}

// metricsInterceptor times each unary etcd call; chained inside kvLimitInterceptor, so the slot wait is excluded.
func metricsInterceptor(s *etcdStats) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		s.observe(etcdMethodName(method), time.Since(start), err)
		return err
	}
}

// EtcdStats returns this node's etcd client call statistics.
func (c *EtcdCluster) EtcdStats() EtcdStats {
	if c.etcdStats == nil {
		return EtcdStats{}
	}
	return c.etcdStats.snapshot()
}
