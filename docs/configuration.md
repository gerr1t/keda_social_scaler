# Configuration

## Trigger metadata

Set per ScaledObject, under `triggers[].metadata` of the `external` trigger.

| Key | Default | Description |
|---|---|---|
| `scalerAddress` | required | `<release>.<namespace>.svc.cluster.local:9090` |
| `provider` | `buffer` | Scheduler integration: `buffer` or `mock` |
| `baselineReplicas` | `1` | Replicas the factors multiply |
| `factors` | `none=1,low=2,medium=5,high=10` | Multiplier per level; decimals allowed (`low=1.5`) |
| `leadTime` | `10m` | How long before publication to scale up. Per level: `10m,high=15m` |
| `holdTime` | `120m` | How long after publication to keep the capacity. Per level allowed |
| `maxReplicas` | none | Extra cap on the desired count. The ScaledObject's `maxReplicaCount` always applies |
| `tagPrefix` | `load:` | Prefix of the load tags |
| `channelIds` | all | Comma-separated channel ids to take into account (e.g. only the shop's Instagram) |
| `buffer.organizationId` | required for Buffer | Buffer organization id |
| `buffer.apiKeyEnv` | `BUFFER_API_KEY` | Environment variable in the scaler that holds the API key. Must start with `BUFFER_API_KEY` (e.g. `BUFFER_API_KEY_SHOP2`) |
| `buffer.pollInterval` | `15m` | How often Buffer is polled (minimum `1m`). See [rate limits](providers/buffer.md#rate-limits-and-poll-budget) |
| `mock.events` | | Mock provider schedule, e.g. `+15m=load:high; 2026-12-01T19:00:00Z=load:low` |

**Formula:** `desired = min(maxReplicas, ceil(baselineReplicas × factor[level]))`, where
`level` is the highest level among posts whose window `[publishAt − leadTime, publishAt + holdTime]`
contains now. Outside any window, `desired = baselineReplicas`.

Keep `baselineReplicas` at or below the ScaledObject's `minReplicaCount`. A higher value
keeps the workload above its minimum all the time.

ScaledObjects that use the same provider account (same organization and API key
variable) share one poller. The first ScaledObject's `buffer.pollInterval` wins, and the
scaler logs a warning when others ask for a different one.

## Recommended HPA behavior

The social trigger asks for the full capacity at once, but the HPA's default scale-up
policy at most doubles the replicas (or adds 4 pods) every 15 seconds. In our tests,
2→20 replicas went 2→6→12→20 over 45 seconds. For bigger jumps, allow larger steps:

```yaml
spec:
  advanced:
    horizontalPodAutoscalerConfig:
      behavior:
        scaleUp:
          stabilizationWindowSeconds: 0
          selectPolicy: Max
          policies:
            - { type: Percent, value: 1000, periodSeconds: 15 }
            - { type: Pods, value: 50, periodSeconds: 15 }
        scaleDown:
          stabilizationWindowSeconds: 300
          policies:
            - { type: Percent, value: 25, periodSeconds: 60 }
```

Scale-down after the hold time is gradual on purpose: the HPA's 5-minute stabilization,
then steps. If real traffic is still high, your reactive trigger keeps the replicas.

## Recommended fallback

```yaml
spec:
  fallback:
    failureThreshold: 3
    replicas: 2
    behavior: currentReplicasIfHigher
```

With the default `behavior: static`, KEDA sets `replicas` when the scaler fails three
times in a row, even if a campaign is running at 20 replicas. `currentReplicasIfHigher`
keeps the current count when it is higher. The scaler itself keeps serving the last
known schedule when the scheduler's API is down (see [Architecture](architecture.md#failure-behavior)),
so the fallback only applies when the scaler is unreachable.

## Helm values

See [`values.yaml`](../deploy/helm/keda-social-scaler/values.yaml) for all values with
comments. The most important ones:

| Value | Default | Description |
|---|---|---|
| `replicaCount` | `2` | Replicas share the schedule through a snapshot ConfigMap |
| `buffer.existingSecret` | | Secret with `BUFFER_API_KEY` (and optionally `BUFFER_API_KEY_<SUFFIX>`) |
| `buffer.allowedOrganizations` | `[]` | Only these organization ids may be used |
| `allowedNamespaces` | `[]` | Only ScaledObjects in these namespaces are served |
| `logLevel` | `info` | `debug` logs every evaluation and API call |
| `snapshots.enabled` | `true` | Persist and share the schedule in a ConfigMap |
| `events.enabled` | `true` | Kubernetes Events on ScaledObjects |
| `observer.enabled` | `false` | Log actual/ready replicas of the target (cluster-wide read) |
| `networkPolicy.enabled` | `true` | Only KEDA may reach gRPC |
| `metrics.serviceMonitor.enabled` | `false` | Prometheus Operator ServiceMonitor |
| `metrics.prometheusRule.enabled` | `false` | Alerts, see [Observability](observability.md#alerts) |
| `tls.enabled` | `false` | gRPC over TLS (and mTLS with `tls.requireClientCert`) |
| `logFile.enabled` | `false` | Also write logs to a file on a volume (labs; requires 1 replica) |

## Environment variables

Set by the chart; listed for running the binary yourself.

| Env | Default | Description |
|---|---|---|
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `LOG_FILE`, `LOG_FILE_MAX_MB` | , `50` | Also append logs to a file; rotate to `<file>.1` at this size |
| `GRPC_ADDR`, `HTTP_ADDR` | `:9090`, `:8080` | Listen addresses (HTTP: `/healthz`, `/readyz`, `/metrics`, `/version`) |
| `SCHEDULE_LOOKBACK` | `6h` | Minimum range before now that is fetched; grows to the longest `holdTime` + 15m |
| `SCHEDULE_HORIZON` | `168h` | How far ahead the schedule is fetched and logged |
| `HEARTBEAT_INTERVAL` | `10m` | INFO `status` line per ScaledObject |
| `SNAPSHOT_CONFIGMAPS`, `SNAPSHOT_PREFIX` | `true`, `keda-social-scaler-schedule` | Snapshot ConfigMaps in `POD_NAMESPACE` |
| `RECORD_EVENTS` | `true` | Kubernetes Events on ScaledObjects |
| `OBSERVE_TARGETS` | `false` | Read the scale target's replicas for the logs |
| `ALLOWED_NAMESPACES` | | Comma-separated namespaces that may use the scaler |
| `BUFFER_API_KEY`, `BUFFER_API_KEY_*` | | Buffer API keys |
| `BUFFER_ALLOWED_ORGANIZATIONS` | | Comma-separated allowed organization ids |
| `BUFFER_API_URL` | `https://api.buffer.com` | For tests |
| `TLS_CERT_FILE`, `TLS_KEY_FILE`, `TLS_CA_FILE` | | Serve gRPC over TLS; with a CA, require client certs |
| `SHUTDOWN_DELAY` | `5s` | Time between becoming unready and stopping, so KEDA moves to another replica |
