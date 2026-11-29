# Getting started

## Prerequisites

- Kubernetes 1.27+
- [KEDA](https://keda.sh/docs/latest/deploy/) 2.17+ (for `fallback.behavior`)
- Helm 3.8+ (OCI charts)
- For Buffer: an API key and your organization id ([how](providers/buffer.md#api-key-and-organization-id))

## 1. Install the scaler

Install it in the namespace where KEDA runs. The chart's NetworkPolicy then only lets
KEDA reach the gRPC port.

```sh
kubectl -n keda create secret generic keda-social-scaler-buffer \
  --from-literal=BUFFER_API_KEY=<your Buffer API key>

helm install keda-social-scaler oci://ghcr.io/gerr1t/charts/keda-social-scaler \
  -n keda --set buffer.existingSecret=keda-social-scaler-buffer

helm test keda-social-scaler -n keda
```

Without Helm: `kubectl apply -n keda -f deploy/manifests.yaml` (rendered from the chart),
then add the secret to the Deployment with `envFrom`.

## 2. Prepare the workload

Remove `spec.replicas` from your Deployment. Otherwise every `kubectl apply` or GitOps
sync resets the replica count that KEDA set.

## 3. Create a ScaledObject

Start from [`deploy/examples/webshop-buffer.yaml`](../deploy/examples/webshop-buffer.yaml).
Three parts matter:

- **The external trigger** with `buffer.organizationId` and `baselineReplicas`.
- **A reactive trigger** (CPU, requests) in the same ScaledObject. The social trigger is a
  floor. The reactive trigger handles more traffic than you expected.
- **`fallback.behavior: currentReplicasIfHigher`.** If the scaler cannot be reached
  during a campaign, KEDA keeps the current replicas instead of dropping to
  `fallback.replicas`.
- **`advanced.horizontalPodAutoscalerConfig.behavior.scaleUp`.** By default the HPA at
  most doubles the replicas (or adds 4) per 15 seconds, so 2→20 takes four steps. Allow
  bigger steps so the floor is reached at once. See
  [Configuration](configuration.md#recommended-hpa-behavior).

## 4. Tag a post

In Buffer, open a scheduled post and add the tag `load:high` (or `low` / `medium`).
Create the tags once under **Tags**. A post has one load tag; if it has several, the
highest wins.

## 5. Verify

```sh
# What the scaler saw and planned:
kubectl -n keda logs deploy/keda-social-scaler | grep -E '"planned scaling"|"schedule changed"'

# Scaling windows as Kubernetes Events:
kubectl describe scaledobject <name>

# Replica floor reported to KEDA:
kubectl get hpa keda-hpa-<name>
```

`planned scaling` lists each upcoming post with `scaleUpAt`, `desiredReplicas` and
`holdUntil`. At `scaleUpAt` you'll see `load level changed` and a `ScaleWindowOpened`
event, and the HPA scales up.

## Try it without Buffer

The `mock` provider serves a fixed schedule from the trigger metadata, so you can see
the whole flow without an account or API key:

```sh
helm install keda-social-scaler oci://ghcr.io/gerr1t/charts/keda-social-scaler -n keda
kubectl create namespace social-demo
kubectl -n social-demo apply -f deploy/examples/mock-demo.yaml
kubectl -n social-demo get deploy,hpa -w
```

The demo schedules a `load:high` post 10 minutes from now with a 5-minute lead time. The
Deployment stays at 2 replicas for 5 minutes, then goes to 20, *before* the post time.
It drops back after the 10-minute hold time.

`mock.events` takes `<time>=<tag>[|<tag>]` entries separated by `;`. `<time>` is either
an offset from when the scaler first saw the ScaledObject (`+10m`) or RFC 3339
(`2026-12-01T19:00:00Z`). Offsets restart when the scaler restarts.
