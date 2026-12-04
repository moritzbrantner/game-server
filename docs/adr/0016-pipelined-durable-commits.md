# Pipelined durable commits

Status: accepted; supersedes the serial backpressure of [ADR 0012](0012-durable-hosted-publication.md). Its publication, fencing and recovery contract is unchanged. [ADR 0018](0018-immediate-durable-publication.md) adds an opt-in that publishes before commit.

## Problem

ADR 0012 held a durable match's runtime mutex across `SnapshotCommitter::commit` on every tick. The tick rate was therefore 1 / (simulate + encode + commit): a replicated commit of 5–8 ms on a quiet disk and 240–630 ms under contention dropped an MMORPG zone to 2–4 Hz (moenarch-games/mmorpg#1448). Every tick also encoded its checkpoint twice, once only to measure it.

## Decision

At most **one commit per match is in flight**, and the simulation keeps ticking at its configured rate while it runs. The runtime mutex is not held across storage I/O, so commands, host input and admission continue as between ordinary ticks.

- **Batches.** When a tick ends and no commit is in flight, the host captures a batch at that tick boundary: the replay journal since the last batch (every tick advanced while the previous commit ran), the canonical checkpoint image and its exact publication frames, all at the batch's last tick, and starts its commit. When a commit lands and ticks advanced while it ran, the next batch is captured at once at the current tick boundary, from that tick's snapshot, instead of at the end of the next tick (moenarch-games/mmorpg#1449): a durable outcome waits for the rest of the commit in flight and one more, never an extra tick between them. `SnapshotCommitBatch` keeps its fields; `journal` may now cover several ticks and `snapshot`/`checkpoint` are at its last tick. Batches reach the committer in tick order and never overlap.
- **Publication stays gated on durability.** A batch's frames are published only after its commit succeeds, so no client ever receives a frame from an uncommitted tick; ticks that did not end a batch are never published on their own (the snapshot channel already keeps only the latest frame). `LiveMatchHost::checkpoint` returns the last committed image. The reliable command `Accepted` acknowledgement keeps its ADR 0012 meaning (accepted into the ordered runtime); durable outcomes are acknowledged through committed snapshots, now up to one window later.
- **Bounded, adjustable window.** `SnapshotPersistence::with_max_uncommitted(window)` bounds simulation ahead of the last durable commit to `ceil(window × tick_hz)` ticks (at least one). The default `DEFAULT_MAX_UNCOMMITTED` is one second (owner decision 2026-12-02: adjustable, a second or longer). The existing `max_batch_bytes` limit also bounds the window: the host estimates the next batch from the pending journal, the last tick's growth (reserved twice: the next tick and the one that captures the batch after the commit lands) and the last batch's checkpoint and publication. When either bound is reached the tick loop waits for the in-flight commit — the previous serial backpressure. `Duration::ZERO` keeps strictly serial commits. A batch that still exceeds the byte limit (a single oversized tick) fails as before.
- **Compaction.** After a commit succeeds, the in-memory replay collapses onto that batch's checkpoint baseline and keeps the records captured after it, which the next batch journals. Nothing is journaled twice or skipped.
- **One encode.** The checkpoint image is encoded once per batch, for both validation and its size.

## Failure, retirement, drain and suspension

- **Commit failure or deadline.** The writer is fenced exactly as in ADR 0012: frozen, persistence unresolved (no recovery image, no unfreeze), connections closed, nothing more published. Ticks advanced after the last committed one are dropped with it, and none of them was ever published, so recovery resumes at exactly the last committed tick.
- **Cancellation and panics.** Host stop aborts the tick task, cancelling the in-flight commit future. If uncommitted ticks existed, the tick task's drop fences the writer as a failed commit. Fencing no longer relies on freezing before each await.
- **Retirement mid-window.** `retire` fences the runtime at once, then lets the in-flight commit settle (bounded by the persistence deadline). Its result is recorded as the committed checkpoint but not published; ticks not yet sent to storage are discarded and the retired writer is marked unresolved. A failed in-flight commit still releases the match.
- **Drain mid-window.** Drain changes admission only: ticks, commits and committed publication continue. A drained host's stop then behaves as above.
- **Empty-match suspension (ADR 0013).** A durable match freezes, the tick task commits the ticks already advanced in one last batch, and `suspend_empty` confirms and returns that committed checkpoint, so the suspended image is exactly the durable boundary. A failed commit keeps the match frozen and fenced.

Exactly one writer per match and epoch is unchanged: consumers keep owning database leases, fencing, grant deduplication and resolution of uncertain outcomes. Replay, journal, checkpoint and wire formats are unchanged.

## Consequences

A slow commit raises publication and durable-acknowledgement latency by up to the window instead of lowering the tick rate. Consumers whose committer assumed one tick per batch must accept multi-tick journals (MMORPG's already reads its journal as a suffix). Applications that want the previous behaviour set the window to zero. Memory grows by at most one window of replay records per match.

## Evidence

`persistence_tests.rs` covers ordering across overlapping commits and deterministic recovery from the committed checkpoint plus a multi-tick journal, publication never ahead of durability, tick- and byte-bound backpressure, failure and deadline mid-window, retirement settling an in-flight commit (succeeding and failing), drain during a commit, suspension mid-window, and the serial window. A paused-clock measurement with a committer that takes 300 ms keeps 20 Hz (60 ticks in 3 s) with publication lagging 6 ticks, against 10 ticks serially.
