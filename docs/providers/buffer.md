# Buffer

The `buffer` provider reads scheduled posts from [Buffer](https://buffer.com) through its
GraphQL API (`https://api.buffer.com`).

## API key and organization id

1. In Buffer, go to **Settings → API** (https://publish.buffer.com/settings/api) and
   create an API key. Store it in a Secret under `BUFFER_API_KEY`:

   ```sh
   kubectl -n keda create secret generic keda-social-scaler-buffer --from-literal=BUFFER_API_KEY=<key>
   ```

2. Find your organization id:

   ```sh
   curl -s https://api.buffer.com -H "Authorization: Bearer $BUFFER_API_KEY" \
     -H 'Content-Type: application/json' \
     -d '{"query":"query { account { organizations { id name } } }"}'
   ```

More accounts: add `BUFFER_API_KEY_<SUFFIX>` keys to the Secret and set
`buffer.apiKeyEnv: BUFFER_API_KEY_<SUFFIX>` in the ScaledObject. Names that don't start
with `BUFFER_API_KEY` are rejected, so a ScaledObject cannot make the scaler send another
secret from its environment.

## Tags

Create the tags `load:none`, `load:low`, `load:medium` and `load:high` once in Buffer.
Then add one to each scheduled post that matters for load. Notes:

- Tags are matched case-insensitively, with surrounding spaces ignored.
- Untagged posts and `load:none` have no effect. They are logged as `skipped` at debug level.
- A tag with the prefix but an unknown level (`load:huge`) is skipped and logged with
  the reason, so typos are visible.
- Buffer's tag API is marked "early preview" by Buffer.

## Which posts count

| Buffer status | Counts | Notes |
|---|---|---|
| `scheduled` | yes | Unless the channel's queue is paused |
| `sending` | yes | |
| `sent` | yes | Its hold time may still run |
| `draft`, `needs_approval`, `error` | no | |

Posts that Buffer publishes as a notification (Instagram/TikTok "notify me") count as
well: the publish time is when the reminder goes out.

## Rate limits and poll budget

Buffer reports its limits in `RateLimit` response headers, per **account**: all keys and
all tools that use the API share them. On the **Essentials** plan we saw:

| Window | Limit | Header example |
|---|---|---|
| 15 minutes | 450 | `"15m"; r=447; t=751` |
| 24 hours | 1,800 | `"24h"; r=1785; t=84152` |
| 30 days | 3,000 | `"30d"; r=2985; t=2589752` |

(`r` = remaining calls, `t` = seconds until reset.) Other plans may have higher limits;
the scaler reads them from the headers, so nothing needs to be configured.

One poll is one API call per 50 posts in the fetched range (`lookBack` + `horizon`), so
normally one call.

| `buffer.pollInterval` | Calls per day | Lasts with 3,000 per 30 days |
|---|---|---|
| 2m | 720 | ~4 days |
| 5m | 288 | ~10 days |
| 10m | 144 | ~21 days |
| **15m (default)** | **96** | **31 days** |
| 30m | 48 | 62 days |

With the default of 15 minutes, the 30-day budget is nearly used up by the scaler alone.
That's why the poller also adapts: after every call it computes
`time until reset ÷ remaining calls × 1.2` for each window, and polls no more often than
that. If another tool uses the same account, the scaler slows down instead of running
into 429s.

**Trade-off.** The poll interval is how long it can take before the scaler sees a new or
changed post. A post scheduled at least `leadTime + pollInterval` ahead (25 minutes with
the defaults) always gets its capacity on time. For last-minute posts, either plan them
earlier or use a plan with a larger quota and a shorter interval.

**Several replicas or clusters.** Replicas in one cluster share the schedule through the
snapshot ConfigMap and cost about one poller. Two clusters (e.g. staging and production)
on the same Buffer account each poll; double the interval or give staging its own
account.

## Limitations

- No webhooks: changes are seen on the next poll.
- Up to 20 pages of 50 posts per poll (1,000 posts in `lookBack` + `horizon`); more is
  logged as a warning.
- `dueAt` is the planned publish time. If Buffer publishes late, the window is based on
  the planned time, and the hold time usually covers the difference.
