# Canonical checkpoint limit apart from the client snapshot limit

Status: accepted; refines [ADR 0011](0011-canonical-replay-baselines.md) and [ADR 0016](0016-pipelined-durable-commits.md). Formats are unchanged.

## Problem

`MAX_SNAPSHOT_PAYLOAD_BYTES` (64 KiB, the `u16` length of a client snapshot frame) also bounded the canonical snapshot inside replay checkpoints, baselines and therefore every durable recovery image. Client frames are player-scoped and stay small; the canonical recovery snapshot grows with the whole match. A 60 Hz MMORPG zone's checkpoint reached 65,930 bytes at about 39 players, so every commit beyond that failed and the host stopped (game-server#105).

## Decision

- **Client wire limit unchanged.** `MAX_SNAPSHOT_PAYLOAD_BYTES` and `MAX_SNAPSHOT_FRAME_BYTES` keep bounding client snapshot frames, fragmentation and reassembly.
- **Canonical format ceiling.** `MAX_CANONICAL_SNAPSHOT_PAYLOAD_BYTES` (64 MiB) bounds the snapshot of a replay `Checkpoint` record and a `Baseline`, on encode and on decode from the record header before its body is read. The replay and recovery formats already carry `u32` lengths, so no format version changes and every existing checkpoint stays readable. Other replay records keep their previous bound, and `MAX_RECOVERY_IMAGE_BYTES` still bounds the whole image.
- **Per-host durable limit.** `SnapshotPersistence::with_max_checkpoint_snapshot_bytes(bytes)` limits the canonical snapshot of each committed checkpoint, default `DEFAULT_MAX_CHECKPOINT_SNAPSHOT_BYTES` (8 MiB); zero or values above the format ceiling are rejected. A batch whose canonical snapshot exceeds it fails closed before storage is called, exactly like an exceeded `max_batch_bytes` (ADR 0016), which still bounds the whole batch.
- **External simulations unchanged.** External simulation protocol version 1 carries every snapshot length, canonical or player-scoped, in a `u16`; its bound is now named `MAX_EXTERNAL_SIMULATION_SNAPSHOT_PAYLOAD_BYTES` (64 KiB, as before) instead of borrowing the client constant. Widening it needs a new protocol version, which waits for an external consumer that needs it.

## Consequences

Durable hosts accept canonical checkpoints up to their configured limit without changing what clients receive. Applications that relied on the 64 KiB cap set the limit explicitly. Hosts without persistence are affected only through the wider decoding ceiling.
