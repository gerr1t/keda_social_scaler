# Troubleshooting

## Nothing happens at the post time

1. **Did the scaler see the post?** Look for it in `schedule changed` or `planned scaling`:

   ```sh
   kubectl -n keda logs deploy/keda-social-scaler | grep '"planned scaling"' | tail -1 | jq .planned
   ```

2. **Not in `planned scaling`?** Run with `logLevel: debug` and check the `skipped`
   reasons in the `evaluation` lines:
   - `no load:<level> tag`: the tag is missing, or the prefix differs from `tagPrefix`.
   - `unknown level tag(s): load:hihg`: typo.
   - `channel not selected`: the post's channel is not in `channelIds`.
   - Not listed at all: the post is a draft, awaits approval, failed, or its queue is
     paused. Or it was created after the last poll: wait one `pollInterval`.
3. **Planned, but no scale-up?** Check the ScaledObject: `kubectl describe scaledobject <name>`.
   Is it `Ready`? Does it point at the right `scalerAddress`? Is `maxReplicaCount` high
   enough? Does `kubectl get hpa` show the external metric?
4. **Scaled, but too late?** The post was scheduled less than `leadTime + pollInterval`
   ahead. See [Buffer rate limits](docs/providers/buffer.md#rate-limits-and-poll-budget).

## The HPA scales up in steps (2 → 6 → 12 → 20)

That's the HPA's default scale-up policy (at most double, or +4 pods, per 15 seconds).
Set `advanced.horizontalPodAutoscalerConfig.behavior.scaleUp` as in
[Configuration](docs/configuration.md#recommended-hpa-behavior).

## Replicas dropped during a campaign

Check the ScaledObject's fallback: `kubectl get scaledobject <name> -o jsonpath='{.status.health}'`.
With `behavior: static`, KEDA sets `fallback.replicas` when the scaler fails three
times. Use `behavior: currentReplicasIfHigher`.

## The scaler gets HTTP 429

```sh
kubectl -n keda logs deploy/keda-social-scaler | grep -E 'rate limit|slowed down'
```

The account's quota is used up, usually the 30-day window on Buffer Essentials.
Causes: a short `buffer.pollInterval`, several clusters or tools on the same account, or
`snapshots.enabled: false` with several replicas. The scaler keeps serving the last
known schedule and waits for `Retry-After`. New posts are not seen until the quota
resets. Check `keda_social_scaler_api_quota_remaining`.

## `schedule is stale`

The last successful poll is older than three poll intervals. Look at the preceding
`schedule poll failed` lines for the error: an invalid or rotated API key
(`Unauthorized`), network policy blocking egress to the scheduler's API, or a 429.

## `invalid trigger configuration`

The error tells which metadata key is wrong. Also shown in the ScaledObject's
conditions. `buffer.apiKeyEnv … is not allowed`: the variable name must start with
`BUFFER_API_KEY`. `PermissionDenied … namespace`: add the namespace to `allowedNamespaces`.

## The replica count resets after a GitOps sync

The Deployment still has `spec.replicas`. Remove it; KEDA owns the replica count.

## KEDA cannot reach the scaler

With `networkPolicy.enabled`, only pods labelled `app.kubernetes.io/name: keda-operator`
(or `keda-operator-metrics-apiserver`) in `networkPolicy.kedaNamespace` may connect.
If KEDA runs in another namespace, set `networkPolicy.kedaNamespace`.
