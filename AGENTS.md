# Agent guidance

## Boundaries
- The runtime is the only authority: it admits, orders commands, ticks and publishes. Games own rules and physics. Do not add a second gameplay, physics or transport authority here.
- Decisions are in `docs/adr/`. They are history: write a new one instead of editing an old one.
- Games pin commits and use different feature sets. Keep public paths and feature names; when code moves, re-export it from the crate root.
- Wire frames, replay logs and recovery files are read by other versions. Changing their bytes needs a new format version and an ADR. `tests/fixtures/` stays byte-identical.

## Where things are
- Client wire layer (`protocol`, `reassembly`, `browser`, `control`, `session`, `simulation`, `external_simulation`): no tokio, builds for wasm32. CI checks it without default features.
- `runtime` is one match. `replay/`, `recovery` and `persistence` are its evidence and storage; `tick` paces it.
- `connection/` is one admitted player. A rule for sessions (welcome, command lane, control, snapshot order, their limits) belongs here, because WebTransport and WebRTC both use it.
- `listener` is the WebTransport socket under `transport` (single match) and `hosting/` (many matches). `webrtc_transport/` is the WebRTC host and guest.
- The tick loops of `tick` and `hosting/live_host` differ on purpose: a hosted match encodes its snapshot under the runtime lock, a single match after releasing it.
- Environment variables are read only in `src/bin/game-server/settings.rs` and listed in `docs/configuration.md`. The library takes config structs.
- Tests of one module sit in it, tests across internals in `src/tests/`, tests of the public API in `tests/`.

## Validation
- `.coding-tooling.json` declares the format, lint, test and build commands. CI runs more: the client wire layer for wasm32, and the experiments in `control/`, `hosting/`, `recovery/` and `netem/`. After touching a `cfg(feature)`, run the wasm32 commands from `.github/workflows/validate.yml` locally.
- `src/benchmarks.rs` is hashed into the benchmark receipts. Any edit to it, even formatting, makes the baselines in `benchmarks/baselines/` incomparable.
- rustfmt skips the bodies of `tokio::select!`. Keep the arms short and call functions from them.
- Never change snapshot compatibility, replay semantics or performance expectations to make a check pass.

Shared conventions: `conventions.json` selects the modules, `coding-tooling conventions resolve` lists the current rules.
