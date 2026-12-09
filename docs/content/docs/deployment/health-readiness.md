---
title: Health & Readiness
description: Health, readiness, and cluster status endpoints for monitoring and orchestration
---

# Health & Readiness

FluxMQ exposes HTTP endpoints for liveness probes, readiness probes, and
cluster status queries. These are designed to integrate with Kubernetes,
load-balancers, and monitoring systems.

All endpoints are served by the health server when `server.health_enabled: true`
(default). The listen address is controlled by `server.health_addr` (default
`:8081`).

## Endpoints

| Endpoint          | Method | Purpose                                        |
| ----------------- | ------ | ---------------------------------------------- |
| `/livez`          | GET    | Liveness probe (same answer as `/health`)      |
| `/readyz`         | GET    | Readiness probe with etcd and raft quorum gate |
| `/health`         | GET    | Liveness probe — is the process alive?         |
| `/ready`          | GET    | Readiness probe — can the node accept traffic? |
| `/cluster/status` | GET    | Cluster membership and leadership info         |

---

## GET /health

Returns `200 OK` if the process is running. Use this for **liveness probes** —
a failure means the process should be restarted.

```json
{
  "status": "healthy"
}
```

This endpoint performs no dependency checks. If the HTTP server can respond,
the process is alive.

---

## GET /ready

Returns a composite readiness assessment of the node's subsystems. Use this
for **readiness probes** — a failure means the node should be removed from
the load-balancer rotation until it recovers.

### Response fields

| Field     | Type   | Description                                                    |
| --------- | ------ | -------------------------------------------------------------- |
| `status`  | string | `"ready"` or `"not_ready"`                                     |
| `mode`    | string | `"nominal"` or `"degraded"` (present when status is `"ready"`) |
| `details` | string | Human-readable reason (present when status is `"not_ready"`)   |
| `checks`  | object | Per-component check results                                    |

Each entry in `checks` contains:

| Field     | Type   | Description                                    |
| --------- | ------ | ---------------------------------------------- |
| `status`  | string | `"up"` or `"down"`                             |
| `details` | string | Optional detail (e.g. peer reachability count) |

### Components checked

| Component   | Failure →     | Condition                                                                                          |
| ----------- | ------------- | -------------------------------------------------------------------------------------------------- |
| **broker**  | 503 not_ready | Broker not initialized                                                                             |
| **storage** | 503 not_ready | Storage not initialized, or `storage.Ping()` returns an error (BadgerDB unreachable, closed, etc.) |
| **cluster** | 503 not_ready | Cluster enabled but NodeID is empty (still initializing)                                           |
| **cluster** | 200 degraded  | Some peers are unreachable (node can still serve local traffic)                                    |

### Nominal (all healthy)

HTTP 200:

```json
{
  "status": "ready",
  "mode": "nominal",
  "checks": {
    "broker": { "status": "up" },
    "storage": { "status": "up" },
    "cluster": { "status": "up" }
  }
}
```

### Degraded (partial peer loss)

HTTP 200 — the node is still operational but cross-node routing is impaired:

```json
{
  "status": "ready",
  "mode": "degraded",
  "checks": {
    "broker": { "status": "up" },
    "storage": { "status": "up" },
    "cluster": { "status": "up", "details": "1/2 peers reachable" }
  }
}
```

Load-balancers should **keep routing traffic** to degraded nodes. The node
can still serve local clients, accept new connections, and route messages to
reachable peers.

### Not ready (hard failure)

HTTP 503:

```json
{
  "status": "not_ready",
  "details": "storage unavailable",
  "checks": {
    "broker": { "status": "up" },
    "storage": { "status": "down", "details": "badger: closed" }
  }
}
```

### Single-node mode

When clustering is disabled, the `cluster` check is omitted:

```json
{
  "status": "ready",
  "mode": "nominal",
  "checks": {
    "broker": { "status": "up" },
    "storage": { "status": "up" }
  }
}
```

---

## GET /livez

Same response as `/health`. Provided so probe paths follow the `/livez` and
`/readyz` convention. Point `livenessProbe` here, never at a readiness
endpoint: a storage or cluster outage must not make the kubelet restart pods.

---

## GET /readyz

Same response shape as `/ready`, with two more checks for clustered nodes:

| Component | Condition checked                                                     |
| --------- | --------------------------------------------------------------------- |
| **etcd**  | The embedded etcd member sees a leader (local state, no network call) |
| **raft**  | Every enabled queue raft group has a leader                           |

Faults are split by scope:

- **Local** (broker, storage, cluster NodeID): always `503 not_ready`.
- **Quorum** (etcd, raft): `503 not_ready` only until the node has seen both
  once since it started, so a rolling restart waits for the restarted node to
  rejoin before moving on. After that a quorum loss returns `200 degraded`:
  it affects every node alike, and failing all of them would remove every
  endpoint at once.
- Unreachable peers: `200 degraded`, as in `/ready`.

The startup gate needs the pods to start in parallel
(`podManagementPolicy: Parallel`) and peer discovery through a headless
service with `publishNotReadyAddresses: true`; with `OrderedReady` the first
pod would wait forever for a quorum the later pods provide.

---

## GET /cluster/status

Returns cluster membership information. Useful for dashboards and debugging
but not intended as a probe target.

`version` is this node's own build. The per-node versions of the whole
cluster are on the admin API's `/api/v1/cluster` endpoint.

### Single-node response

```json
{
  "node_id": "single-node",
  "version": "v1.0.0",
  "is_leader": false,
  "cluster_mode": false,
  "sessions": 42
}
```

### Cluster response

```json
{
  "node_id": "node-1",
  "version": "v1.0.0",
  "is_leader": true,
  "cluster_mode": true,
  "sessions": 128
}
```

<Callout type="warn">
The health listener is unauthenticated, and `/cluster/status` reports the exact
build this node runs. Keep the health port on an internal network reachable by
your probes and dashboards rather than publishing it, so a reachable endpoint
cannot be matched against advisories for that build. The same applies to the
admin API, which reports a version per node.
</Callout>

---

## Kubernetes integration

### Pod spec example

```yaml
livenessProbe:
  httpGet:
    path: /livez
    port: 8081
  initialDelaySeconds: 5
  periodSeconds: 10

readinessProbe:
  httpGet:
    path: /readyz
    port: 8081
  initialDelaySeconds: 10
  periodSeconds: 5
```

### Interpreting degraded mode

Kubernetes readiness probes only look at the HTTP status code. Since degraded
returns `200`, the pod stays in the ready pool. To alert on degraded state,
scrape `/ready` from your monitoring system and check the `mode` field:

```text
# Example: alert when any FluxMQ node reports degraded for >5m
fluxmq_ready_mode{mode="degraded"} == 1
```

(This assumes you export the mode as a metric or scrape the JSON endpoint.)

---

## Configuration

```yaml
server:
  health_enabled: true    # Enable health endpoints (default: true)
  health_addr: ":8081"    # Listen address (default: ":8081")
```
