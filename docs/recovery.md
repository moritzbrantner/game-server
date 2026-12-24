# Graceful recovery and replay

Set `GAME_SERVER_RECOVERY_PATH` to enable replay-backed graceful restart recovery for the single-match transport. On SIGTERM or Ctrl-C the runtime drains, freezes authoritative mutation, writes a bounded recovery image atomically, and then closes established sessions. On the next successful endpoint startup the image is verified, authoritative state and command watermarks are reconstructed, and saved sessions become disconnected/reconnectable before the consumed image is removed.

Recovery persistence is intentionally fail-closed: malformed evidence prevents startup, failed shutdown persistence resumes the live runtime, recovery I/O does not hold the runtime mutex, and the reliable welcome handshake is time-bounded so a peer cannot retain capacity indefinitely. The bound covers writing the welcome, not the client's acknowledgement of it; a welcome that was completely written is never rolled back. This is graceful restart recovery rather than per-command crash journaling.

Replay verification and recovery share one interpreter that enforces increasing player identities and strictly increasing command sequences per player and command lane. Replay format version 3 adds lane-aware command records. Logs without reliable-lane commands still encode byte-identically as version 1, or as version 2 when they contain digest checkpoints, and older logs decode as datagram commands. Recovery restores both lane watermarks. Retired identities cannot be reused, commands require a live player, and recovery images must end with an authoritative checkpoint. These checks enforce runtime rules even when the supplied simulation would accept an impossible history. See [the replay authority decision](adr/0002-replay-authority.md).

For a simulation that supports canonical cold restore, implement `GameSimulation::restore_checkpoint` and call `MatchRuntime::checkpoint_replay` at an application-selected tick boundary. It returns an immutable recovery image and replaces the in-memory replay prefix with a canonical baseline, retaining active player/lane watermarks and the retired identity ceiling. Recovery restores that checkpoint and interprets only subsequent records through the existing replay engine; sessions still resume with fenced connection epochs. The callback defaults to rejection, so existing games must explicitly opt in.

Capture performs no storage I/O and proves no durability: retain the previous durable checkpoint/journal until the new image and its reference have committed. A database/object-store adapter owns publication ordering, bounded journal retention and economic acknowledgement. Version 5 is selected only for logs containing a baseline; ordinary logs retain their version 1–4 bytes. Client wire and outer recovery-image versions are unchanged. See [canonical replay baselines](adr/0011-canonical-replay-baselines.md).

For process-hosted matches, pass the `PreparedMatchHost` from `prepare_match_host_for_recovery` to `MatchHostServer::new`. The demo server enables this path with `GAME_SERVER_MATCH_IDS` and `GAME_SERVER_RECOVERY_DIR`; `GAME_SERVER_RECOVERY_PATH` remains single-match only.

A hosted recovery directory is a versioned bundle containing an exact sorted match manifest and one existing `RecoveryImage` per `MatchId`:

```text
host.recovery/
  manifest
  alpha.recovery
  beta.recovery
```

The complete configured match set must match the manifest exactly. Startup reads and validates every per-match image off the async runtime and fails closed if any image, manifest entry, or directory entry is missing, extra, malformed, or incompatible. The validated bundle is consumed only after the WebTransport endpoint has bound successfully, so a bind/TLS failure does not discard restart evidence.

Dynamic applications use `prepare_live_match_host_for_recovery(fresh_ids, factory, max_matches, reconnect_grace_ticks, config)` and pass the `PreparedLiveMatchHost` to `MatchHostServer::new`. `PreparedLiveMatchHost::host()` supplies the management clone before serving. On a fresh start, the factory constructs the supplied initial IDs, which may be empty. On recovery, the bounded, sorted manifest supplies the complete ID set to the factory; fresh/default IDs are ignored so retired matches are not recreated. The consumer must reconstruct each ID's original rules/configuration. Replay and sessions are restored through the same verification path as static hosting. Empty bundles are valid and preserve empty membership; over-capacity or malformed manifests fail before the factory is called. Bundle consumption still happens only after endpoint binding succeeds.

On graceful hosted shutdown, new admissions drain first. After the grace window every runtime is frozen, all per-match recovery images are produced, and the complete bundle is staged in a sibling temporary directory before one directory rename publishes it. If image creation or persistence fails, all frozen runtimes are resumed while the host remains drained/unready; existing sessions, reconnects, and deterministic ticks can therefore continue while a later shutdown signal retries persistence, without admitting new nondurable match state.
