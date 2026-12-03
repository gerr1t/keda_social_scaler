# Observability

## Logs

JSON on stdout. Every line has `time`, `level` and `msg`; scaling lines have
`scaledObject`, `loadLevel` and `desiredReplicas`.

| Message | Level | When |
|---|---|---|
| `keda-social-scaler starting` | INFO | Startup, with version and settings |
| `starting schedule poller` | INFO | First ScaledObject for a provider account |
| `restored schedule snapshot` | INFO | Schedule loaded from the snapshot ConfigMap at startup |
| `schedule changed` | INFO | A poll returned a different schedule (`via`: `provider` or `shared snapshot`), with all posts |
| `planned scaling` | INFO | Upcoming scale-ups per ScaledObject changed: `postId`, `loadLevel`, `desiredReplicas`, `scaleUpAt`, `publishAt`, `holdUntil` |
| `first evaluation` / `load level changed` | INFO | The floor changed, with `previousLoadLevel` and the active windows |
| `status` | INFO | Heartbeat per ScaledObject (`HEARTBEAT_INTERVAL`) with the next 3 planned scale-ups |
| `polling slowed down to stay within the API quota` | INFO | Effective poll interval raised (`quotaWindow`, `effectiveInterval`) |
| `schedule poll failed; keeping last known schedule` | WARN | API error, with `nextPollIn` |
| `schedule is stale; using last known schedule` | WARN | Last success is more than 3 poll intervals ago |
| `evaluation` | DEBUG | Every KEDA call, with active windows, skipped posts, and (with `observer.enabled`) the target's actual and ready replicas |
| `buffer api call` | DEBUG | Every API call with HTTP status, duration and `rateLimit` header |

Timeline of one ScaledObject (needs `logLevel: debug` and `observer.enabled: true`):

```sh
kubectl -n keda logs deploy/keda-social-scaler --since=6h \
  | jq -r 'select(.msg=="evaluation" and .observed)
      | "\(.time[11:19]) \(.loadLevel) desired=\(.desiredReplicas) spec=\(.observed.specReplicas) ready=\(.observed.readyReplicas)"' \
  | uniq -f1
```

## Kubernetes Events

Recorded on the ScaledObject (`events.enabled`, default on):

| Reason | When |
|---|---|
| `ScaleWindowOpened` | Level went from none to low/medium/high: post id, publish time, floor, hold-until |
| `LoadLevelChanged` | Level changed within a window (e.g. an overlapping `load:high` post) |
| `ScaleWindowClosed` | Back to none: floor back to `baselineReplicas` |

```sh
kubectl describe scaledobject webshop
kubectl get events --field-selector involvedObject.kind=ScaledObject
```

Kubernetes keeps Events for one hour by default. Use logs or metrics for history.

## Metrics

`/metrics` on the HTTP port (8080). Enable `metrics.serviceMonitor.enabled` for the
Prometheus Operator.

Logs, events and the per-ScaledObject metrics carry a `trigger` id: the provider plus a
short hash of the trigger metadata (for example `buffer-3f2a9c1d`). A ScaledObject can
have several social triggers (two Buffer accounts, or Buffer plus a mock for testing);
each keeps its own level and reports its own floor, and the HPA takes the highest.

| Metric | Labels | Meaning |
|---|---|---|
| `keda_social_scaler_desired_replicas` | `namespace`, `scaledobject`, `trigger` | Floor reported to KEDA |
| `keda_social_scaler_load_level` | `namespace`, `scaledobject`, `trigger` | 0 none, 1 low, 2 medium, 3 high |
| `keda_social_scaler_active_windows` | `namespace`, `scaledobject`, `trigger` | Open windows |
| `keda_social_scaler_polls_total` | `source`, `result` | `success`, `shared`, `error`, `rate_limited` |
| `keda_social_scaler_poll_duration_seconds` | `source` | API call duration |
| `keda_social_scaler_schedule_last_success_timestamp_seconds` | `source` | Age: `time() - …` |
| `keda_social_scaler_poll_interval_seconds` | `source` | Effective interval (after quota slow-down) |
| `keda_social_scaler_schedule_events` | `source` | Posts in the cache |
| `keda_social_scaler_api_quota_remaining` | `source`, `window` | Remaining API calls per window |
| `keda_social_scaler_api_quota_reset_seconds` | `source`, `window` | Seconds until reset (at the last poll) |
| `keda_social_scaler_grpc_requests_total` | `method`, `code` | Calls from KEDA |
| `keda_social_scaler_build_info` | `version`, `commit` | Always 1 |

Plus the standard Go and process metrics.

## Alerts

`metrics.prometheusRule.enabled: true` installs:

| Alert | Fires when |
|---|---|
| `KedaSocialScalerDown` | No scaler target is up for 5 minutes |
| `KedaSocialScalerScheduleStale` | Schedule older than 3 poll intervals for 10 minutes |
| `KedaSocialScalerPollsFailing` | Only failed polls for 30 minutes |
| `KedaSocialScalerQuotaLow` | Fewer than 50 API calls left in any window |

## Health

| Endpoint | Meaning |
|---|---|
| `GET /healthz` | Liveness: the process answers |
| `GET /readyz` | Readiness: serving; turns 503 during shutdown |
| gRPC `grpc.health.v1.Health` | `SERVING` for `""` and `externalscaler.ExternalScaler` |
| `GET /version` | Version, commit and build date |

Readiness stays OK while the schedule is stale: an unready scaler makes KEDA use its
fallback, which is worse than serving the last known schedule. Staleness is reported by
logs, metrics and alerts.
