---
title: Running in Production
description: Production checklist covering performance, scaling, observability, and operational safety
---

# Running in Production

**Last Updated:** 5th February 2026

Production readiness is workload-dependent. Use the benchmark suites in `benchmarks/` and validate on your target hardware and network before making production commitments.

## Benchmarking

- See `benchmarks/README.md` for available benchmarks and how to run them.
- Run benchmarks on the same class of hardware you plan to deploy.
- Capture results with `-benchmem` and keep baselines in version control if needed.

## Practical Tuning Levers

- `max_connections` on every listener you expose (`server.mqtt.tcp.*`, `server.mqtt.websocket.*`, `server.amqp*`): protect the broker from excess concurrent connections. Counted on accepted sockets, so a peer that connects without completing a handshake still consumes quota
- `read_timeout` and `write_timeout` on `server.mqtt.tcp.*` and `server.mqtt.websocket.*`: evict peers that stall before a session starts, or that stop reading afterwards. Both default to `60s`; leaving them at `0` removes the bound
- `session.max_sessions`: cap active MQTT sessions
- `broker.max_message_size`: limit payload size, and with it the memory a peer can make the broker buffer before it is authenticated
- `session.max_offline_queue_size` and `session.max_inflight_messages`: control per-client memory usage
- `session.max_send_queue_size` and `session.disconnect_on_full`: tune slow-subscriber behavior under fan-out
- `session.slow_consumer_timeout`: cut subscribers that stop draining their send queue
- `server.memory_high_watermark`: refuse new MQTT connections near `GOMEMLIMIT` instead of being OOM killed
- `queues.*.limits`: bound queue depth, message size, and TTL

## Durability

- `storage.recover_on_startup` is `false` by default, which means a corrupted
  log segment fails startup rather than being silently truncated. Keep it that
  way: it turns silent data loss into a startup error you can act on. Enable it
  deliberately, after taking a backup, when you have decided to discard the
  damaged tail. See [Storage](/reference/configuration-reference).

## OS and Runtime Considerations

- Ensure file descriptor limits are high enough for your target connection count.
- Tune TCP keepalive and timeouts based on your workload (IoT vs low-latency systems).
- Measure with production-like TLS settings if TLS is enabled in production.
- For Go runtime and GC tuning (`GOGC`, `GOMEMLIMIT`), see [Performance Tuning](/deployment/performance-tuning).

### Kernel limits for many connections

Each device holds one socket on the broker and, behind a TCP or TLS proxy,
two on the proxy host. Check these before passing ~100,000 devices:

| Limit | Why | Starting point |
| ----- | --- | -------------- |
| `nofile` (broker and proxy) | One descriptor per connection; the proxy needs two. | ≥ 2 × devices per process |
| `net.netfilter.nf_conntrack_max` | Each device takes two entries through a proxy (device → proxy, proxy → broker). A full table drops packets silently. The default 262,144 fills at ~130,000 devices. | ≥ 4 × devices on the host |
| `net.ipv4.ip_local_port_range` | A proxy reaches one broker `ip:port` from one source IP with at most ~28,000 ports by default. | Widen the range, give the proxy several source IPs (`proxy_bind`), or add broker listeners |
| `net.core.somaxconn`, listener backlog | A reconnect storm queues thousands of SYNs at once. | 4096 or more |
| `net.ipv4.tcp_mem`, socket buffers | Idle IoT sockets need little buffer; defaults sized for bulk transfer waste memory at scale. | Measure under load before changing |

Keep broker and proxy ports out of `ip_local_port_range`, or a burst of
outgoing connections can hold a port a container needs to bind on restart.

### Reconnect storms

In a cluster every MQTT CONNECT makes 3–4 etcd calls (session owner check,
ownership claim, subscriptions). On an 8-CPU test VM with three nodes, etcd
sustained about 1,900 calls/s, roughly 600 new sessions/s for the whole
cluster: 100,000 devices took 4–5 minutes to come back after all dropped at
once. Clients should reconnect with exponential backoff and random jitter so
a network blip does not turn into a synchronized storm.

## Cluster Scaling

- Clustering spreads sessions and subscriptions across nodes but requires etcd coordination.
- Use multiple nodes to improve availability and distribute connections.
- Queue replication is optional and configured via `cluster.raft`.

## Security Basics

- Prefer TLS/mTLS listeners in `server.*.tls` and `server.*.mtls`.
- If you enable inter-broker transport TLS, configure `cluster.transport.tls_*`.
- Use `ratelimit.*` to protect against connection and message floods.

## Observability

- Enable OpenTelemetry metrics via `server.metrics_enabled` and `server.metrics_addr`.
- Consider enabling traces only for debugging (`server.otel_traces_enabled`).

For configuration details, see [Configuration reference](/reference/configuration-reference).
