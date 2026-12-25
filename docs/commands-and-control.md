# Commands, control and trusted inputs

## Connection and delivery

The single-match server, the hosted server and WebRTC peers share one internal connection module for admission, welcome rollback, command ingestion (datagrams and the reliable command lane), snapshot delivery, and reliable control. Hosted routing binds the match identity before entering that module. Server tasks own their connection and tick tasks; each connection owns its control exchanges, so canceling the owner also cancels pending work. See [the connection lifecycle decision](adr/0001-shared-connection-lifecycle.md).

The welcome, command rejections and control responses count as delivered once the server has written and finished them locally. The server does not wait for the client's ACK, and a client that reads exactly one frame and drops the stream is fine. The five-second welcome bound covers opening and writing. Rollback applies only to a welcome that was never completely written, so the token from a received welcome stays valid: after an outage the session is usable on the same connection, or the connection ends and that token (the latest one, after a reconnect) resumes the same player within grace. See [the local stream finish decision](adr/0009-local-stream-finish.md).

## Reliable command lane

Datagram commands stay best-effort and latest-wins, which suits held input. One-shot commands that must arrive exactly once use the reliable command lane instead. It is an ordered, acknowledged path into the same deterministic command/tick path. The runtime keeps an independent per-player watermark for each `CommandLane` (`Datagram`, `Reliable`), so later datagram commands never make a reliable command stale. `MatchRuntime::submit_lane_command` takes the lane, and `submit_command` stays the datagram lane. Simulations receive the lane through `GameSimulation::apply_lane_command`, whose default delegates to `apply_command`.

A client opens one bidirectional stream per connection and writes the header from `encode_command_lane_header()`: `GSCL`, lane format version `1`, and protocol version `3`. Then it writes the existing `encode_command` frames in order. The server answers each frame, in order, with one fixed `RELIABLE_COMMAND_ACK_BYTES` (7-byte) ack that `decode_reliable_command_ack` reads. The ack bytes are the protocol version, kind `6`, a big-endian `u32` sequence, and an outcome:

- `Applied`: the command was applied and admitted to replay.
- `Duplicate`: the sequence is at or below the reliable watermark, so it was already applied, possibly on an earlier connection. It is not applied again.
- `Rejected`: the simulation returned an ADR-0005 `command_rejected`. Neither the sequence nor replay admission is consumed, so the client may send the same sequence again later. The ack is the only rejection signal on the lane; the private kind-5 payload is not sent for lane commands.

The reliable watermark survives disconnect and reconnect within the grace window. It resets only when the player is removed. After a reconnect, a client opens a new lane and sends every unacknowledged command again in order; each command is applied exactly once.

The lane fails closed. These faults close the connection with protocol close code `1`:

- a wrong header, version, or kind;
- sequence zero;
- a declared payload above `MAX_COMMAND_PAYLOAD_BYTES`;
- a partial frame followed by FIN;
- a frame that does not complete within ten seconds of its first byte;
- a fatal simulation error;
- a second lane on one connection.

A FIN at a frame boundary only ends the lane. A command that reaches a frozen runtime is not acknowledged; the connection closes with code `3`, and the client sends the command again after it reconnects. The lane is a task owned by the connection. It holds the runtime lock only for the synchronous submission and never while it waits for I/O. A stalled lane, or a client that never reads its acks, therefore never blocks ticks, snapshots, datagram ingestion, or control. Streams are classified by their first four bytes without taking a control permit, under the existing five-second control deadline.

See [the reliable command lane decision](adr/0008-reliable-command-lane.md).

## Reliable control

Realtime game commands and latest authoritative snapshots use WebTransport datagrams; one-shot game commands can use the [reliable command lane](#reliable-command-lane). Transactional/session control uses an independent versioned request/response frame over bidirectional WebTransport streams that start with `GSCT`. Each payload is bounded to 4 KiB, each exchange is time-bounded to five seconds, and each connection can have at most four control exchanges in flight.

Single-match applications opt in with `SingleMatchServer::control` and provide a `ControlService`. Hosted applications use `MatchHostServer::control` and provide a `MatchControlService`, which receives the validated `MatchId` in addition to the authenticated player ID and connection epoch. That preserves fencing identity even when different matches both allocate player ID 1. Neither control service has access to `GameSimulation`; authoritative game mutation therefore remains on the deterministic command/tick path.

Control handlers run off the async runtime. A server instance admits at most 64 handler executions at once, and that permit remains occupied until the synchronous handler actually exits even if its WebTransport exchange has already timed out. This prevents repeated transport timeouts from creating an unbounded tail of detached blocking work.

A refused request and a response payload above 4 KiB are both answered with a rejected response. Only that request fails; the WebTransport session or WebRTC peer stays connected.

Handler dispatch rechecks the connection epoch after waiting for capacity and after entering the blocking pool. Closing a connection cancels its pending exchanges; canceling an exchange also cancels handlers still queued in the blocking pool. A synchronous handler that has already started cannot be interrupted. It runs without holding the simulation lock and remains responsible for fencing delayed external side effects using its control context.

## Trusted host inputs

`MatchRuntime::submit_host_input(player_id, payload)` applies trusted server data
through `GameSimulation::apply_host_input` in order with accepted commands, before
the next tick. The callback rejects by default, must be deterministic, and must
leave state unchanged on error. Perform storage I/O before submitting; replay and
recovery use the captured bytes without reading external storage again. Payloads
use `MAX_COMMAND_PAYLOAD_BYTES`; host inputs do not consume client sequences.

While serving, trusted application code uses
`LiveMatchHost::submit_host_input(match_id, player_id, connection_epoch, payload)`.
It rechecks connection ownership under the runtime lock and rejects drained,
frozen, retired or missing matches/players. No client wire route exposes this API.
Games still own validation, admission policy, durable leases and idempotency IDs.

Logs containing host inputs encode as replay version 4 (record kind 7); existing
logs retain their version 1–3 encoding. Older readers reject version 4. Recovery
images retain their outer format and embed the versioned replay log. Host input
payloads are private recovery data and omitted from debug output.

Data that belongs to the whole match rather than a player, such as the server's
calendar day, goes through `MatchRuntime::submit_match_input(payload)` /
`LiveMatchHost::submit_match_input(match_id, payload)` and
`GameSimulation::apply_match_input`. It needs no admitted player or connection
epoch, so it reaches a match nobody is connected to, with the same ordering,
atomicity, drain/freeze/retirement checks and default rejection. Logs containing
match inputs encode as replay version 6 (record kind 9). See
[the match-level input decision](adr/0019-match-level-trusted-inputs.md).
