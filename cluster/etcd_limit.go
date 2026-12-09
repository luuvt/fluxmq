// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc"
)

// etcdMaxInflightKV caps concurrent KV requests from one node. In a reconnect
// storm the excess waits here, within each caller's deadline, rather than
// piling onto etcd until it refuses with "too many requests".
const etcdMaxInflightKV = 128

const etcdKVMethodPrefix = "/etcdserverpb.KV/"

// kvLimitInterceptor admits at most limit etcd KV calls at a time. Watches and
// lease keep-alives are streams and are not limited. stats may be nil.
func kvLimitInterceptor(limit int, stats *etcdStats) grpc.UnaryClientInterceptor {
	slots := make(chan struct{}, limit)
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if !strings.HasPrefix(method, etcdKVMethodPrefix) {
			return invoker(ctx, method, req, reply, cc, opts...)
		}
		start := time.Now()
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		if stats != nil {
			stats.waitNanos.Add(uint64(time.Since(start)))
			stats.inflight.Add(1)
			defer stats.inflight.Add(-1)
		}
		defer func() { <-slots }()
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}
