# keda-social-scaler

[![CI](https://github.com/gerr1t/keda_social_scaler/actions/workflows/ci.yml/badge.svg)](https://github.com/gerr1t/keda_social_scaler/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/gerr1t/keda_social_scaler?sort=semver)](https://github.com/gerr1t/keda_social_scaler/releases)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

**Preemptive autoscaling from your social media schedule.** A [KEDA](https://keda.sh)
external scaler that adds capacity *before* a scheduled post goes live, based on the
expected load you tag the post with. The first supported scheduler is [Buffer](https://buffer.com).

📖 Background and homelab test results: [Preemptive scaling with KEDA and Buffer](https://www.gerrittamboer.com/en/blog/preemptive-scaling-with-keda-and-buffer)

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
2. The scaler polls the scheduler in the background (Buffer: every 15 minutes by default)
   and caches the schedule.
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

## Quick start

Requires KEDA 2.17 or newer (for `fallback.behavior`). Install the chart in KEDA's namespace:

```sh
kubectl -n keda create secret generic keda-social-scaler-buffer --from-literal=BUFFER_API_KEY=<key>
helm install keda-social-scaler oci://ghcr.io/gerr1t/charts/keda-social-scaler \
  -n keda --set buffer.existingSecret=keda-social-scaler-buffer
```

Add a trigger to the ScaledObject of your workload:

```yaml
spec:
  fallback:                              # never scale a campaign down if the scaler is unreachable
    failureThreshold: 3
    replicas: 2
    behavior: currentReplicasIfHigher
  triggers:
    - type: external
      metricType: AverageValue
      metadata:
        scalerAddress: keda-social-scaler.keda.svc.cluster.local:9090
        provider: buffer
        buffer.organizationId: "<your organization id>"
        baselineReplicas: "2"
    - type: cpu
      metricType: Utilization
      metadata: { value: "70" }
```

No Buffer account? [Try it with the mock provider](docs/getting-started.md#try-it-without-buffer).

## API limits: read this before you go live

Social media schedulers allow few API calls, and a scaler that polls all day uses them up.
**Buffer** reports these limits per account (shared by all API keys of that account).
These are the values we saw on the Essentials plan:

| Window | Calls |
|---|---|
| 15 minutes | 450 |
| 24 hours | 1,800 |
| **30 days** | **3,000** (about 100 per day) |

The 30-day budget is the one that matters. A 2-minute poll interval (720 calls per day)
uses it up in about four days, and it does not refill until the 30-day window resets.
After that every poll gets HTTP 429 and the schedule goes stale.

How the scaler deals with this:

- **The default poll interval is 15 minutes.** That is 96 calls per day and stays within
  3,000 per 30 days. The cost: a post you schedule less than about `leadTime + 15m` ahead
  may get its capacity late. Posts planned hours or days ahead are not affected.
- **One poller per account.** All ScaledObjects that use the same organization share
  one poller and cache.
- **Replicas share the schedule** through a snapshot ConfigMap. A replica skips its own
  API call when another replica polled recently, so 2 replicas cost about the same as 1.
- **It slows down on its own** when the `RateLimit` headers say the quota is running low:
  it spreads the remaining calls over the time until the window resets (with 20%
  headroom for other clients on the same account), and logs
  `polling slowed down to stay within the API quota`.
- **It honours `Retry-After`** on HTTP 429 and keeps serving the last known schedule.
- **Other tools use the same quota.** If anything else uses your Buffer API (Zapier,
  scripts, another cluster), the scaler sees less budget and polls less often.

Watch `keda_social_scaler_api_quota_remaining` and the `KedaSocialScalerQuotaLow` alert,
and see [docs/providers/buffer.md](docs/providers/buffer.md#rate-limits-and-poll-budget)
for the poll budget per plan.

## Documentation

| | |
|---|---|
| [Getting started](docs/getting-started.md) | Install, first ScaledObject, try it without Buffer, verify |
| [Configuration](docs/configuration.md) | Trigger metadata, Helm values, environment, recommended HPA behavior and fallback |
| [Architecture](docs/architecture.md) | Components, data flow, design decisions, failure behavior |
| [Buffer](docs/providers/buffer.md) | API key, organization id, tags, statuses, rate limits |
| [Writing a provider](docs/providers/writing-a-provider.md) | Add another scheduler |
| [Observability](docs/observability.md) | Logs, Kubernetes Events, metrics, alerts |
| [Troubleshooting](TROUBLESHOOTING.md) | "Nothing happens", step-wise scale-up, fallback, 429s |
| [Roadmap](ROADMAP.md) · [Changelog](CHANGELOG.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) | |

## Development

```sh
make help        # all targets
make test        # unit + in-process gRPC tests
make test-e2e    # kind + KEDA end-to-end test (needs docker, kind, helm)
```

## License

Apache 2.0. `internal/externalscaler` is vendored from
[kedacore/keda](https://github.com/kedacore/keda) (Apache 2.0).
