# Security policy

## Reporting a vulnerability

Please do **not** open a public issue. Report it privately through
[GitHub's private vulnerability reporting](https://github.com/gerr1t/keda_social_scaler/security/advisories/new).
You'll get a response within a week. Once a fix is released, we credit you in the
advisory unless you prefer otherwise.

## Supported versions

Only the latest minor release receives security fixes.

## Verifying releases

Release images are signed with cosign (keyless, GitHub OIDC) and come with an SBOM and
build provenance:

```sh
cosign verify ghcr.io/gerr1t/keda_social_scaler:<version> \
  --certificate-identity-regexp 'https://github.com/gerr1t/keda_social_scaler/.github/workflows/release.yml@refs/tags/v.*' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

## Hardening notes

- Keep `networkPolicy.enabled` on, so only KEDA can reach the gRPC port.
- On shared clusters, set `allowedNamespaces` and `buffer.allowedOrganizations`: anyone
  who can create a ScaledObject can otherwise make the scaler use its API key for
  another organization the key has access to.
- Scheduler API keys belong in the scaler's Secret, never in ScaledObject metadata.
- Consider `tls.enabled` (and `tls.requireClientCert`) when network traffic inside the
  cluster is not trusted.
