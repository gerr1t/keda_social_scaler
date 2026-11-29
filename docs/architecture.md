# Architecture

## Components

```
                 ┌──────────────────────────── keda-social-scaler ─────────────────────────────┐
 Buffer API ◄────┤ provider (buffer) ◄── source: poller + cache ◄── scaler: gRPC ExternalScaler ├◄── KEDA operator
 (GraphQL)       │      │                    │   ▲                        │                      │
                 │      │ RateLimit headers  │   │ snapshot               │ Events, metrics      │
                 └──────┼────────────────────┼───┼────────────────────────┼──────────────────────┘
                        ▼                    ▼   │                        ▼
                   poll interval       ConfigMap (per account)   ScaledObject events, /metrics
```

| Package | Role |
|---|---|
| `internal/core` | Pure logic: load levels, tag parsing, config, windows and evaluation. No I/O. |
| `internal/providers` | `Provider` interface and registry. `buffer` (GraphQL API) and `mock` (fixed schedule). |
| `internal/source` | One poller per provider account: background polling, cache, snapshot sharing, quota-aware interval. |
| `internal/scaler` | KEDA's `ExternalScaler` gRPC service: evaluates the cached schedule at the current time, logs decisions, records Events and metrics. |
| `internal/kube` | Minimal Kubernetes client (no client-go): snapshot ConfigMaps, Events, target observation. |
| `internal/metrics` | Prometheus metrics. |
| `internal/externalscaler` | KEDA's `externalscaler.proto` and generated code, vendored from KEDA. |

## Data flow

1. **Polling (provider → cache).** On the first KEDA call for a ScaledObject, the scaler
   starts a poller for its provider account. It fetches posts with a publish time in
   `[now − lookBack, now + horizon]`, including posts that were already published,
   because their hold time may still run.
2. **Evaluation (KEDA → scaler).** KEDA calls `GetMetrics` every `pollingInterval` and
   keeps a `StreamIsActive` stream open. Each call evaluates the cached schedule *at
   that moment*. Polling and evaluation are separate, so a window opens on time even if
   the last poll was 14 minutes ago.
3. **Scaling (KEDA → HPA).** The metric value is the desired replica count, with target
   `1` and type `AverageValue`, so the HPA computes exactly that count. The HPA takes the
   maximum over all triggers, which makes this trigger a floor.

## Design decisions

**External scaler, not a KEDA built-in.** A built-in scaler would have to live in KEDA's
repository and release cycle. An external scaler is a separate deployment that any KEDA
2.x cluster can use, and it can hold state (the cached schedule) that KEDA's per-call
scaler model doesn't provide.

**Baseline × factor, not a fixed replica count per level.** `baselineReplicas` describes
the workload, the factors describe the campaign. The same tags (`load:high`) then work
for a small frontend (2 × 10) and a larger API (5 × 4) without having to know absolute
numbers in the marketing tool.

**Maximum, not sum, for overlapping posts.** Two posts going out at the same time rarely
double the traffic: mostly the same audience sees both. Adding them up would
over-provision. When you expect more, tag the post a level higher.

**Hold time, then hand back.** The scaler answers one question: is a peak coming that
reactive scaling cannot catch? After the hold time, normal scaling takes over and
decides how many replicas real traffic needs. Scale-down follows the HPA's
`behavior.scaleDown`.

**Tags in the scheduler, not configuration in the cluster.** The person who plans the
campaign knows the expected impact. A tag next to the post keeps that knowledge where it
is created, with no ticket to the platform team.

**Polling, not webhooks.** Buffer has no webhooks for scheduled posts. Polling also
works when the scaler restarts; the snapshot covers the gap.

## Failure behavior

| Situation | Behavior |
|---|---|
| Scheduler API down or returns errors | Keep serving the last known schedule. WARN `schedule poll failed`; after 3 intervals WARN `schedule is stale`. Windows of posts already in the cache open and close on time. |
| HTTP 429 | Wait for `Retry-After`, keep the last schedule, metric `polls_total{result="rate_limited"}`. |
| Quota running low | Poll interval grows automatically (INFO `polling slowed down…`). |
| Scaler restarts during an API outage | The schedule is restored from the snapshot ConfigMap. |
| No schedule at all (first start, API down, no snapshot) | gRPC `Unavailable` → KEDA counts failures → `fallback` (use `currentReplicasIfHigher`). |
| Scaler unreachable | KEDA `fallback`. With 2 replicas and a PDB, one replica normally stays reachable. |
| Invalid trigger metadata | gRPC `InvalidArgument`; KEDA marks the ScaledObject not ready and logs the error. |
| Namespace not allowed | gRPC `PermissionDenied`. |

## Replicas and shared state

The scaler is stateless apart from the cache. Each replica polls on its own, but before
calling the API it reads the account's snapshot ConfigMap: if another replica stored a
schedule within the last 90% of the poll interval, it uses that instead. Poll times
have ±10% jitter so replicas don't poll at the same moment. In the worst case, both
replicas poll and the API usage doubles for a moment. Kubernetes Events get names
derived from their content, so a transition that both replicas see is stored once.

## Security model

- The scheduler API key lives in the scaler's environment (a Secret), never in
  ScaledObject metadata: KEDA does not pass TriggerAuthentication parameters to external
  scalers. A ScaledObject can only choose *which* `BUFFER_API_KEY*` variable to use.
- The NetworkPolicy only lets KEDA reach the gRPC port. Anyone who can create
  ScaledObjects can still use the scaler through KEDA, so on shared clusters use
  `allowedNamespaces` and `buffer.allowedOrganizations`.
- Only post ids, publish times, statuses, channel ids and tags are fetched and stored;
  never post contents.
- RBAC: configmaps get/create/update in its own namespace; events create cluster-wide;
  read access to ScaledObjects and their targets only with `observer.enabled`.
