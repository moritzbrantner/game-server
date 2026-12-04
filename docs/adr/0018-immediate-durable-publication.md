# Immediate publication for durable matches

Status: accepted; an opt-in alternative to the publication gate of [ADR 0012](0012-durable-hosted-publication.md) and [ADR 0016](0016-pipelined-durable-commits.md). The default and every format are unchanged.

## Problem

A durable match publishes a tick only after the batch carrying it commits (ADR 0016). A consumer whose database is slow or far away therefore sees its players' snapshots, and every outcome they acknowledge, lag by storage latency. MMORPG measured acknowledgement latency following database latency and missing its 250 ms target from 3 ms one-way (moenarch-games/mmorpg#1548). Its owner then decided that the database holds cold state only (logged-out characters, handoffs, periodic snapshots), never something a player needs next frame or next second, and that a crash may lose recent progress. MMORPG's [ADR 0023](https://github.com/moenarch-games/mmorpg/blob/main/docs/adr/0023-hot-zone-state-cold-database.md) (proposed with moenarch-games/mmorpg#1548) records that design. It needs a durable match whose publication does not wait for storage, while commits keep their order, bounds and fencing.

## Decision

`SnapshotPersistence::with_publication(DurablePublication)` selects when a durable match publishes a tick:

- **`DurablePublication::AfterCommit`** (the default) keeps ADR 0012/0016 exactly: a tick is published only after the batch carrying it commits, from frames captured with that batch.
- **`DurablePublication::Immediate`** publishes every tick as soon as it is simulated, the way a host without persistence does: shared frames are encoded at once, player-scoped connections project the live runtime when they handle the tick. The batch carries no publication frames, so `max_batch_bytes` bounds the journal and checkpoint only.

Everything else of ADR 0016 holds in both modes:

- **Commits.** Batches are captured at tick boundaries and reach `SnapshotCommitter::commit` in tick order, at most one in flight per match, each journal the replay suffix since the previous batch. The deterministic tick order, replay, journal, checkpoint and wire formats are unchanged.
- **Bounds.** `with_max_uncommitted` and `max_batch_bytes` still stall the tick loop when reached (serial backpressure), and an oversized batch or checkpoint snapshot still fails closed before storage. Under immediate publication the window bounds the memory held for uncommitted ticks and how far storage may fall behind, no longer what clients see.
- **Fencing.** A failed or timed-out commit, cancellation or a panic with uncommitted ticks fences the writer as before: frozen, persistence unresolved, connections closed, nothing more published or committed. One writer per match and epoch is unchanged; consumers keep owning leases, fencing and grant deduplication.
- **Acknowledgements.** The reliable command `Accepted` acknowledgement and `submit_host_input` never waited on storage and still do not. What changes is the snapshot that shows an outcome: under immediate publication it is the next published tick, not the next committed one.
- **Checkpoints, retirement, drain, suspension.** `LiveMatchHost::checkpoint` returns the last committed image in both modes. Retirement settles the in-flight commit and discards ticks not yet sent to storage; drain keeps committing; empty-match suspension commits the advanced ticks and suspends exactly that committed boundary.

## Recovery under immediate publication

Clients may have seen ticks that never committed. When the writer fails or the host crashes, those ticks are lost: recovery restores the last committed checkpoint plus its committed journal, exactly as in ADR 0016, and resumes at the last committed tick, which may be earlier than the last tick a client received. Reconnecting clients receive the recovered state and must accept that it may be older than what they last saw (a snapshot's tick can go backwards across a recovery).

Recovery evidence is still only what committed: no uncommitted tick is ever recovered or half-recovered, and the replay stays deterministic from that boundary. What an application may promise its players is its own policy. A consumer that grants economically meaningful outcomes must not treat a published, uncommitted tick as durable: MMORPG keeps reward receipts atomic with the character record that holds them, so a lost tick loses its reward together with its receipt and the reward can be earned again exactly once (its ADR 0023).

Immediate publication still cannot be combined with the generic graceful file-recovery bundle (ADR 0012); durable hosts recover through their application's committed evidence.

## Consequences

- Hosts that opt in decouple tick, snapshot and acknowledgement latency from storage latency up to the uncommitted window; beyond it, a slow store still stalls the tick loop, and a failed store still fences the writer.
- A crash or failed commit can roll back what clients already saw, by at most the uncommitted window plus the commit in flight.
- The default is unchanged, so other consumers are unaffected. A player-scoped match under immediate publication no longer projects every connected player at batch capture.

## Evidence

`persistence_tests.rs`: the default is `AfterCommit` and the existing ADR 0016 tests still hold; under `Immediate`, every tick is published while the first commit is pending and the next batch still carries every later tick and recovers deterministically from the committed checkpoint; the tick window still stalls ticking and publication; a failed commit still fences the writer with no later publication or commit, while the committed checkpoint stays behind the ticks clients saw.
