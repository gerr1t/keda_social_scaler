# Roadmap

Ideas, roughly in order. Open an issue to discuss or pick one up.

## Next

- **More schedulers:** Hootsuite, Later, Sprout Social, Meta Business Suite, or a
  generic iCal/JSON feed for marketing calendars without an API.
- **Baseline snapshot:** use the replica count right before the window (instead of a
  fixed `baselineReplicas`) as the base for the factor, for workloads whose normal load
  varies a lot during the day.
- **Event-driven refresh:** webhooks or push from schedulers that support them, to
  reduce polling and see last-minute posts sooner.

## Later

- Learn factors from history: compare the requested floor with the replicas the
  reactive trigger needed afterwards, and suggest better factors per channel.
- Per-channel factors (an Instagram post may bring more visitors than a LinkedIn post).
- ScaledJob support (pre-warm worker pools).
- Grafana dashboard.
- Artifact Hub listing.

## Not planned

- Load testing or traffic generation: this scaler only decides *when* to add capacity.
