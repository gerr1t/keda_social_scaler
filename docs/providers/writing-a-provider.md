# Writing a provider

A provider turns a scheduler's API into a list of `core.LoadEvent`s. Everything else
(tags to levels, windows, factors, caching, snapshots, metrics, gRPC) is shared.

## The interface

```go
// internal/providers/provider.go
type Provider interface {
	Name() string                 // "buffer", used as `provider:` in trigger metadata
	Key() string                  // account identity; equal keys share one poller and cache
	Fetch(ctx context.Context, from, to time.Time) ([]core.LoadEvent, error)
	PollInterval() time.Duration
}

type Factory func(meta map[string]string) (Provider, error)
```

Optional interfaces:

- `BudgetReporter` (`Budgets() []Budget`): report remaining quota per rate-limit window.
  The poller then slows down before the quota runs out.
- `RetryAfterError` on returned errors (`RetryAfter() time.Duration`): the poller waits
  at least that long before the next call.

## Rules

1. **Return raw tags.** Don't interpret `load:` tags in the provider. `core.LevelFromTags`
   does that with the ScaledObject's `tagPrefix`.
2. **Include published posts.** `Fetch` is called with `from` in the past (at least the
   longest hold time). Return posts that were already published with `StatusPublished`.
3. **Skip what will not be published:** drafts, failed posts, paused queues.
4. **`Key()` must identify the account and credentials**, not the ScaledObject, so that
   ScaledObjects on the same account share one poller (and API quota).
5. **Read credentials from the scaler's environment**, never from metadata. Restrict
   which variables metadata may select (see `buffer.apiKeyEnv`).
6. **Fetch only what you need:** id, publish time, status, channel and tags. No post
   contents.
7. **Validate metadata strictly** and return clear errors. They show up in KEDA's
   ScaledObject status.
8. **Prefix provider-specific keys** with the provider name: `<name>.organizationId`.

## Register it

```go
// cmd/keda-social-scaler/main.go
providers.Register(myprovider.Name, myprovider.Factory(log))
```

## Test it

- Unit test `Fetch` against an `httptest.Server` with recorded responses, including
  pagination, errors, 429 and the rate-limit headers (see `internal/providers/buffer/buffer_test.go`).
- Optionally, add a live test that only runs when credentials are set in the
  environment (see `live_test.go`).
- `internal/providers/mock` is the smallest complete provider.
