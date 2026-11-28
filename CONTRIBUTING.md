# Contributing

Thanks for helping! Issues and pull requests are welcome, especially new scheduler
providers.

## Development

Requirements: Go (version in `go.mod`), and for the chart and end-to-end tests Helm,
Docker and [kind](https://kind.sigs.k8s.io).

```sh
make help            # all targets
make test            # unit + in-process gRPC tests (race detector, coverage)
make lint            # golangci-lint
make check-fmt vuln  # formatting, govulncheck
make helm-lint manifests
make test-e2e        # kind + KEDA; takes about 10 minutes
```

Read-only test against the real Buffer API:

```sh
BUFFER_API_KEY=... BUFFER_ORGANIZATION_ID=... go test -run TestLive -v ./internal/providers/buffer/
```

Each run costs one API call from your account's quota.

## Pull requests

- Keep changes focused; one topic per PR.
- Add tests. Logic in `internal/core` should be covered by plain unit tests.
- Changed the chart? Run `make manifests` and commit `deploy/manifests.yaml`.
- Add a line under `[Unreleased]` in `CHANGELOG.md` for user-visible changes.
- CI must pass: lint, tests, Helm lint, generated manifests, e2e.

## Adding a provider

See [docs/providers/writing-a-provider.md](docs/providers/writing-a-provider.md).

## Releasing (maintainers)

1. Move `[Unreleased]` in `CHANGELOG.md` to `[X.Y.Z]` and merge.
2. `git tag vX.Y.Z && git push origin vX.Y.Z`.
3. The release workflow builds and signs the image, publishes the chart with
   `appVersion` X.Y.Z and creates the GitHub Release.
