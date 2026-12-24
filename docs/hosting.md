# Hosting many matches

`MatchHostServer` serves any `HostSource` over one WebTransport listener: a `MatchHost`, `LiveMatchHost`, `PreparedMatchHost` or `PreparedLiveMatchHost`, each converting with `From`. The [README](../README.md#serve-a-game) shows the builder.

`MatchHost` owns a bounded set of homogeneous `MatchRuntime` instances inside one process. Match IDs are URL-safe ASCII identifiers capped at 64 bytes, iteration is deterministic, and placement fails closed on duplicate IDs, process drain, or configured match capacity. Failed placement returns a `PlacementFailure` containing the original ID and runtime intact, so authoritative state is never discarded merely because placement must be retried elsewhere. Existing per-match player capacity remains owned by each simulation/runtime rather than being duplicated in the host.

`MatchHostServer` routes admission, reconnect, commands, authoritative snapshots, and reliable control to the addressed hosted runtime. Each match has an independent snapshot channel and tick loop; player/session numbering and command watermarks stay isolated by `MatchId`. Unknown or malformed routes fail closed before admission.

## Adding and removing matches while serving

For applications that create matches while serving, construct `LiveMatchHost::new(MatchHost::new(max_matches)?)`, retain a clone as the trusted management handle, and pass it to `MatchHostServer::new`. Live hosts accept an empty host. `is_serving()` becomes true only after TLS and endpoint startup; placement before that point fails with `NotServing`. An empty live process is then ready to accept placement. Placement capacity is reported separately, so a full process can still be ready to serve its existing matches. Each status request observes current membership; retired IDs disappear from match status routes.

The consumer constructs the simulation and runtime, chooses the public match ID, and owns any game-specific creation policy, idempotency, and expiration policy. `place(id, runtime).await` serializes duplicate-ID, capacity, and process-drain checks inside the host and starts an independent tick task before returning. A failed placement returns `LivePlacementFailure`; `into_parts()` retains the supplied runtime intact. The trusted `inspect` callback can read a runtime under its lock, but must not block or publish private canonical data. Neither management capability is a browser credential, and gameplay changes still enter through the normal sequenced command path.

`retire(&id).await` immediately removes the route from admission, freezes the old runtime to fence commands and reconnects, closes active sessions, and stops its tick task before freeing the capacity slot. Repeated or unknown retirement returns `UnknownMatch`. Caller cancellation does not abandon retirement. An ID can be reused only after retirement finishes; the replacement has a fresh runtime and rejects the old runtime's reconnect tokens. Retirement discards that match's state rather than saving a recovery image. Placement and retirement return `Draining` once process drain begins. Trusted application retry paths can query `is_draining().await`; this observation serializes with process drain, rather than inferring it from individual match flags. A serving handle has one transport owner and cannot be served again after shutdown; dropping that owner stops its tasks even if an application retains a management clone.

For idle expiry, `retire_if_unoccupied(&id).await` checks occupied player slots (reconnectable sessions included) and fences admission in one transition under the match's runtime lock: if an admission already holds a slot it returns `MatchOccupied` and leaves the match running; otherwise it freezes the runtime before releasing that lock, so a racing admission or reconnect is refused before any lease, then retires as `retire` does. `UnknownMatch` confirms the match is absent; `Draining`, `NotServing` and `LifecycleFailed` leave it in place for a later retry. `retire` stays the unconditional administrative path.

## Draining and status

Draining is explicit at both match and process level. Process shutdown marks the full host draining before the grace window, so new admissions fail while existing reconnects can still use their addressed runtime.

Hosted serving can additionally expose a read-only HTTP status surface through `MatchHostServer::status`. The demo server enables it for `GAME_SERVER_MATCH_IDS` mode on `GAME_SERVER_STATUS_PORT` (default `8080`). The contract is versioned by `HOST_STATUS_CONTRACT_VERSION` and exposes:

```text
GET /healthz
GET /readyz
GET /status
GET /matches/<match-id>/healthz
GET /matches/<match-id>/readyz
GET /matches/<match-id>/status
```

Health is process liveness and remains `200` during an intentional drain. Readiness means the hosted process or addressed runtime is available to serve gameplay rather than whether another match can be placed; a host already at its configured match count can therefore still be ready. Process and match readiness return `503` once draining begins, while `/status` reports the drain flag and current host membership and match capacity facts. Unknown match routes and mutating methods fail closed. The status surface deliberately does not duplicate game rules, transport admission, or mutable gameplay counters.

## Durable publication

For application-owned durable storage, opt into `LiveMatchHost::with_persistence(host, SnapshotPersistence::new(service, timeout, max_batch_bytes)?)`. `SnapshotCommitter` receives an immutable snapshot, the replay journal records since its previous batch and a canonical recovery checkpoint at the batch's last tick. Its cancellable async future returns success only after the required commit. Replay capture and canonical checkpoint restore must be enabled, and the application's initial recovery basis must already be durable.

One commit per match is in flight and the match keeps ticking at its configured rate meanwhile; the next batch carries every tick since. Frames are published only after the batch carrying them commits. `SnapshotPersistence::with_max_uncommitted(window)` bounds that uncommitted simulation (default `DEFAULT_MAX_UNCOMMITTED`, one second; `Duration::ZERO` keeps serial commits); when the window or the byte limit is reached the tick loop waits for the commit. `SnapshotPersistence::with_max_checkpoint_snapshot_bytes(bytes)` limits the canonical snapshot of each committed checkpoint (default `DEFAULT_MAX_CHECKPOINT_SNAPSHOT_BYTES`, 8 MiB, at most `MAX_CANONICAL_SNAPSHOT_PAYLOAD_BYTES`), independently of the 64 KiB client snapshot frame limit ([ADR 0017](adr/0017-canonical-checkpoint-limit.md)). Retirement settles the in-flight commit without publishing it and discards later ticks; drain does not pause commits; empty-match suspension commits the advanced ticks and suspends that committed checkpoint. Player-scoped connections never reproject newer uncommitted state. Deadline, commit failure or an exceeded configured byte or checkpoint snapshot limit freezes the writer, drops its unpublished ticks and closes its connections, so recovery resumes at the last committed tick; recovery retry cannot unfreeze it. Other matches keep their independent ticks. Call `LiveMatchHost::checkpoint` to obtain the latest committed image for a periodic object upload; it remains available while a newer tick is waiting on storage. Append committed journal segments through `ReplayLog::append_journal` when reconstructing recovery evidence.

`SnapshotPersistence::with_publication(DurablePublication::Immediate)` opts a durable host out of that publication gate ([ADR 0018](adr/0018-immediate-durable-publication.md)): every tick is published as soon as it is simulated, as without persistence, while batches keep committing in tick order, one in flight, within the same window and byte limits, and a failed commit still fences the writer. Clients may then have seen ticks that a crash or failed commit loses; recovery resumes at the last committed tick. The default, `DurablePublication::AfterCommit`, keeps the gate.

This service supplies ordering/publication, not a database, zone lease or economy implementation. The existing reliable command `Applied` ACK is in-memory acceptance; economically durable outcomes appear in committed snapshots. Control handlers returning economic results must commit before replying. Durable hosts use application-owned recovery and cannot also enable generic graceful file-recovery bundles. See [durable publication](adr/0012-durable-hosted-publication.md), [pipelined durable commits](adr/0016-pipelined-durable-commits.md) and [immediate durable publication](adr/0018-immediate-durable-publication.md).

## Empty-match suspension and cold admission

Hosts may opt into `LiveMatchHost::suspend_empty(match_id, confirmation_timeout, confirm)` to unload an empty runtime after its immutable recovery image is confirmed recoverable. Active and reconnectable sessions prevent suspension. Confirmation runs outside the runtime lock; failure retains a frozen resident match for retry, and canceling the caller does not discard an unverified runtime. Consumers own durable storage, empty grace policy and default-frozen game time.

Before sharing/serving the host, `with_cold_admission(Arc<dyn ColdMatchResolver<S>>, timeout)` enables restoration of known missing matches on the existing validated WebTransport route. Concurrent cold requests serialize and recheck residence; resident matches bypass the hook. Errors and deadlines refuse admission, without creating fresh fallback state. See [the suspension decision](adr/0013-empty-match-suspension.md) for ownership and recovery requirements. These hooks do not implement a game-specific offline progression policy or storage backend.
