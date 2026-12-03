# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0]

First release.

### Added
- KEDA external scaler that raises a replica floor before scheduled social media posts
  go live: `ceil(baselineReplicas × factor[level])` from `leadTime` before until
  `holdTime` after each post tagged `load:low|medium|high`.
- Buffer provider (GraphQL API) and a mock provider for demos and tests.
- Quota-aware polling: 15-minute default for Buffer, automatic slow-down from the
  `RateLimit` headers, `Retry-After` on HTTP 429.
- Schedule snapshots in a ConfigMap: shared between replicas and restored after a
  restart during an outage of the scheduler's API.
- Kubernetes Events on ScaledObjects: `ScaleWindowOpened`, `LoadLevelChanged`,
  `ScaleWindowClosed`.
- Prometheus metrics, example alerts, gRPC health service, `/readyz`, `/version`.
- Helm chart (OCI) with NetworkPolicy, PodDisruptionBudget, ServiceMonitor and
  PrometheusRule; rendered `deploy/manifests.yaml`.
- Optional TLS/mTLS, namespace allowlist, Buffer organization allowlist.
- Several social triggers on one ScaledObject keep their own state: logs, events and
  the `load_level`, `desired_replicas` and `active_windows` metrics carry a `trigger`
  id (found in the release candidate, where two triggers flipped each other's level).
- Multi-arch images (amd64, arm64) with SBOM and provenance, signed with cosign.

[Unreleased]: https://github.com/gerr1t/keda_social_scaler/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/gerr1t/keda_social_scaler/releases/tag/v0.1.0
