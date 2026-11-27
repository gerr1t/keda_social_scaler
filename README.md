# keda-social-scaler

**Preemptive autoscaling from your social media schedule.** A [KEDA](https://keda.sh)
external scaler that adds capacity *before* a scheduled post goes live, based on the
expected load you tag the post with. The first supported scheduler is [Buffer](https://buffer.com).

## Why

A small webshop normally gets 5 visitors a minute. Then the Black Friday post goes live,
and 500 visitors arrive at once. Reactive autoscaling (CPU, memory, request rate) only
reacts after the load is there. Then the metrics have to be scraped, the HPA has to act,
and pods have to be scheduled, pulled, started and warmed up. During those minutes,
visitors get errors or a slow site. Campaigns live on impulse purchases, and someone who
hits an error page rarely comes back.

The marketing calendar already knows when the peak will happen. This scaler reads it.

## How it works

1. Tag scheduled posts in your scheduler with the expected load:
   `load:none`, `load:low`, `load:medium` or `load:high`. `load:none` (for example a
   recruitment post) and untagged posts have no effect.
2. The scaler polls the scheduler (Buffer: every 2 minutes) and caches the schedule.
3. From `leadTime` (default 10 minutes) before a tagged post until `holdTime` (default
   120 minutes) after it, the scaler asks for
   `ceil(baselineReplicas × factor[level])` replicas (default factors: none 1, low 2,
   medium 5, high 10). Overlapping posts don't add up; the highest level wins.
4. After the hold time, it returns to `baselineReplicas` and your regular triggers take over.

The scaler reports the desired replica count as a metric with target 1, so the HPA
requests exactly that many replicas. Because the HPA uses the maximum over all
triggers, this trigger acts as a **floor**: keep your CPU or request-based trigger in
the same ScaledObject to handle more load than expected.

```
 Buffer (scheduled posts + tags) ──poll──► keda-social-scaler ──gRPC──► KEDA ──► HPA ──► Deployment
                                                                         ▲
                                         CPU / request triggers ─────────┘  (HPA takes the max)
```

## Install

Requires KEDA 2.x.

```sh
kubectl -n keda create secret generic keda-social-scaler-buffer --from-literal=BUFFER_API_KEY=<key>
kubectl apply -f deploy/scaler.yaml
```

Create a Buffer API key under **Settings → API** (https://publish.buffer.com/settings/api).
The key is read from the scaler's environment. It is never put in ScaledObject metadata,
because KEDA does not pass TriggerAuthentication parameters to external scalers.

Then add a trigger to your ScaledObject (full example in
[`deploy/example-scaledobject.yaml`](deploy/example-scaledobject.yaml)):

```yaml
  triggers:
    - type: external
      metricType: AverageValue
      metadata:
        scalerAddress: keda-social-scaler.keda.svc.cluster.local:9090
        provider: buffer
        buffer.organizationId: "<your organization id>"
        baselineReplicas: "2"
```

## Trigger metadata

| Key | Default | Description |
|---|---|---|
| `provider` | `buffer` | Scheduler integration: `buffer` or `mock` |
| `baselineReplicas` | `1` | Replicas the factors multiply |
| `factors` | `none=1,low=2,medium=5,high=10` | Multiplier per level |
| `leadTime` | `10m` | How long before publication to scale up; per level: `10m,high=15m` |
| `holdTime` | `120m` | How long after publication to hold the capacity; per level allowed |
| `maxReplicas` | none | Extra cap on the desired count (the ScaledObject's `maxReplicaCount` always applies) |
| `tagPrefix` | `load:` | Prefix of the load tags |
| `channelIds` | all | Comma-separated channel ids to take into account |
| `buffer.organizationId` | required | Buffer organization id |
| `buffer.apiKeyEnv` | `BUFFER_API_KEY` | Name of the environment variable in the scaler that holds the API key (for multiple accounts) |
| `buffer.pollInterval` | `2m` | How often Buffer is polled (minimum 1m). Mind Buffer's rate limits |
| `mock.events` | | For testing: `+15m=load:high; 2026-12-01T19:00:00Z=load:low` |

### Buffer specifics

- Uses Buffer's GraphQL API (`https://api.buffer.com`). Posts with status `scheduled`, `sending`
  and `sent` count; drafts, posts awaiting approval, failed posts and posts in a paused
  queue don't.
- Rate limits are per Buffer account and shared by all keys (Essentials: 450 requests per
  15 minutes, 1,800 per day). All ScaledObjects that use the same organization share one poller.
- If Buffer is unreachable, the scaler keeps using the last known schedule. If there has never
  been a successful poll, it returns an error and KEDA's `fallback` applies.

### Finding your organization id

```sh
curl -s https://api.buffer.com -H "Authorization: Bearer $BUFFER_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"query":"query { account { organizations { id name } } }"}'
```

## Logging

JSON logs to stdout, and optionally to a file so you can review the history after a restart.

| Env | Default | Description |
|---|---|---|
| `LOG_LEVEL` | `info` | `debug` logs every evaluation, every post and every API call |
| `LOG_FILE` | | Also append logs to this file (for example on a PVC) |
| `LOG_FILE_MAX_MB` | `50` | Rotate the log file to `<file>.1` at this size |
| `OBSERVE_TARGETS` | `true` | Log the target Deployment's actual and ready replicas next to the desired count |
| `HEARTBEAT_INTERVAL` | `10m` | Interval of the INFO `status` line per ScaledObject |
| `SCHEDULE_HORIZON` | `168h` | How far ahead the schedule is fetched (and logged as planned scaling) |
| `SCHEDULE_LOOKBACK` | `6h` | How far back published posts are fetched; must exceed the longest `holdTime` |

Key INFO messages: `schedule changed`, `planned scaling` (when each post will scale which
ScaledObject to how many replicas), `load level changed` and `status`.

## Adding a scheduler

Implement `providers.Provider` (`Name`, `Key`, `Fetch`, `PollInterval`), return posts as
`core.LoadEvent` values with their raw tags, and register a factory in `main.go`. Tag-to-level
mapping, windows and scaling are shared by all providers. See `internal/providers/mock` for a
minimal example.

## Development

```sh
go test -race ./...
# read-only test against the real Buffer API:
BUFFER_API_KEY=... BUFFER_ORGANIZATION_ID=... go test -run TestLive -v ./internal/providers/buffer/
```

## License

Apache 2.0. `internal/externalscaler` is vendored from
[kedacore/keda](https://github.com/kedacore/keda) (Apache 2.0).
