# Snapshots

## Visibility

`GameSimulation::snapshot()` is the canonical authoritative snapshot used by replay and recovery. Simulations with fully shared state keep the default `SnapshotScope::Shared`; the transport encodes that snapshot once per tick and, when the frame fits a connection's datagram budget, sends that same datagram to every connection. A shared frame above the budget is fragmented separately for each connection, from that connection's current budget, while its connection task holds the runtime lock. Connections can then receive different datagrams, and the copy and allocation cost grows with connection count and frame size (see [Snapshot fragmentation](#fragmentation)).

Games with private state must opt into `SnapshotScope::PlayerScoped` and implement `snapshot_for(player_id)`. The default projection fails closed instead of falling back to the canonical snapshot. In that mode the transport publishes only an update signal, then asks the authoritative runtime for the addressed player's projection before encoding a datagram. Canonical snapshot bytes therefore never enter the connection broadcast channel. The projected snapshot carries its own hash over the player-visible payload, while replay and recovery continue to verify the canonical full-state snapshot.

Both shared and player-scoped delivery validate the current connection epoch under the runtime lock before sending. A disconnected or replaced lease cannot receive a snapshot through the connection module.

`GameSimulation::connection_changed(player_id)` lets Rust consumers invalidate ephemeral presentation state, such as tentative placements, after an accepted disconnect or reconnect. Stale epochs and invalid reconnect tokens produce no notification. The default is a no-op; implementations must keep canonical snapshots and gameplay unchanged. These notifications are intentionally absent from replay. Recovery restores sessions offline, and the first accepted reconnect notifies the simulation before it can serve that connection.

`GameSimulation::expired_admissions()` lets a game bound sessions that never finished its own admission step, such as a character claim. Before each tick the runtime removes every reported player that still has a session exactly like an expired reconnect slot: the slot is freed, the removal is recorded for replay and the connection closes at its next snapshot. The default expires nobody.

This boundary is intended for hidden-information games such as card games. It keeps visibility policy in the supplied game simulation rather than duplicating game rules in WebTransport handlers.

## Fragmentation

A connection sends each encoded snapshot frame as one WebTransport datagram when it fits the connection's current datagram budget. A larger frame is split into snapshot fragment datagrams instead of closing the connection. The budget is read again for every snapshot because it follows the QUIC path MTU estimate, which can shrink after admission, for example after black-hole detection or connection migration. If the path still refuses a fragment, the rest of that snapshot is not sent and the next snapshot uses the new budget. A connection sends at most one frame per tick and never a tick older than one it already sent. A player-scoped projection is built when the connection handles a publication, so a connection that falls behind could otherwise build the same tick twice with different bytes. The fragments of one tick therefore always belong to one frame. Concatenating the chunks of one tick in index order gives the exact bytes of the normal snapshot frame, so the reassembled frame is verified by `decode_snapshot`, including its state hash.

Fragment datagrams use frame kind `4` within protocol version 3. Integers are big-endian:

| Bytes | Field |
| --- | --- |
| 0 | Protocol version, `3` |
| 1 | Frame kind, `4` |
| 2..10 | Snapshot tick, `u64` |
| 10 | Fragment index, below the fragment count |
| 11 | Fragment count, `1..=64` |
| 12..14 | Chunk length, `u16`, non-zero; the datagram length must match exactly |
| 14.. | Chunk bytes |

One snapshot uses at most `MAX_SNAPSHOT_FRAGMENTS` (64) fragments. Every fragment except the last carries a full chunk. Any datagram budget of at least `MIN_FRAGMENTED_DATAGRAM_BYTES` (1,039 bytes) carries the largest legal snapshot frame (65,555 bytes). WebTransport budgets derived from QUIC's 1,200-byte minimum packet size are normally above that bound. If a snapshot would still need more fragments, for example because a peer advertised a smaller datagram limit, the connection closes with the existing datagram-budget error instead of sending part of a snapshot.

Rust clients pass every received datagram to `SnapshotReassembler::accept` and use one reassembler per connection. It returns whole snapshots directly and fragmented snapshots once every fragment has arrived and the frame verifies. Delivered ticks strictly increase. Stale datagrams, duplicate fragments, and fragments of superseded ticks are ignored. The reassembler keeps at most four incomplete snapshots and 131,110 chunk bytes; when either bound is reached, the oldest incomplete snapshot is dropped. An incomplete snapshot that stores no new fragment during 256 datagrams (`SNAPSHOT_REASSEMBLY_MAX_IDLE_DATAGRAMS`) is dropped as well, so abandoned fragments at any tick, including far-future ticks, cannot hold the bounds. Malformed or inconsistent datagrams return an error and leave the reassembler usable. `SnapshotReassemblyStats` exposes deterministic counters for each outcome. Clients that manage their own buffering can classify a datagram with `decode_snapshot_datagram`.

Losing one fragment loses that snapshot only; the next snapshot replaces it. The chance of losing a snapshot grows with its fragment count, so games should still keep player-scoped projections compact. Fragmentation removes the size cliff; it does not make large snapshots free.

The fragment kind is additive. Command, snapshot, and welcome frames are unchanged, and servers send fragments only for snapshots that previously closed the connection. Version-3 clients therefore keep working for snapshots within the budget. Browser clients that need larger snapshots implement the layout above; `BROWSER_PROTOCOL_CONTRACT.max_snapshot_fragments` publishes the bound. See [the snapshot fragmentation decision](adr/0004-snapshot-fragmentation.md).
