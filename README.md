# game-server

A Rust runtime for server-authoritative multiplayer games. A game implements `GameSimulation`; this crate admits players, orders their commands, ticks the match, publishes snapshots, and survives reconnects and restarts.

## Ownership

`game-server` owns:

- match and session identity, admission, reconnect and lifecycle;
- tick scheduling and command ordering;
- authoritative snapshots, replay evidence and recovery;
- the WebTransport and WebRTC transports;
- hosting and draining many matches in one process.

It does **not** own game rules, matchmaking, accounts, rankings or physics. Games run their own physics in their simulation crates.

## Features

| Feature | Adds |
| --- | --- |
| `transport` (default) | The native host: single-match and multi-match servers, replay, recovery |
| none (`default-features = false`) | Only the client wire layer: codecs, snapshot reassembly, routes. Builds for `wasm32-unknown-unknown` |
| `browser-transport` | `BrowserSession`, a WebTransport client for wasm in browsers |
| `webrtc-transport` | `WebRtcHost` and `WebRtcClient` for home-hosted matches |

## Serve a game

One match:

```rust
let (stop, shutdown) = tokio::sync::mpsc::channel(1);
SingleMatchServer::new(simulation, DEFAULT_RECONNECT_GRACE_TICKS, config)
    .control(my_control_service)      // optional, default RejectControlService
    .shutdown(shutdown)               // optional; each message requests a graceful drain
    .serve()
    .await?;                          // TransportError
```

Many matches behind one listener:

```rust
MatchHostServer::new(host, transport_config)
    .control(my_control_service)      // optional, default RejectMatchControlService
    .status(MatchHostStatusConfig { port: DEFAULT_HOST_STATUS_PORT }) // optional
    .shutdown(shutdown)               // optional; each message requests a graceful drain
    .serve()
    .await?;                          // MatchHostServerError
```

## Run the demo server

It needs a TLS certificate. Browsers accept a self-signed one by its hash if it is ECDSA and valid for at most 14 days:

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout key.pem -out cert.pem -days 10 -subj /CN=localhost -addext subjectAltName=IP:127.0.0.1
GAME_SERVER_MATCH_IDS=alpha,beta cargo run --bin game-server
```

This serves `https://127.0.0.1:4433/game/matches/alpha` and `/beta`, with [status](docs/hosting.md#draining-and-status) on port 8080. [Server configuration](docs/configuration.md) lists every variable.

## Documentation

- [Clients](docs/clients.md): routes, origins, the protocol contract and the wasm client layer
- [Snapshots](docs/snapshots.md): visibility per player, fragmentation and reassembly
- [Commands, control and trusted inputs](docs/commands-and-control.md): the reliable command lane, control requests, server-side inputs
- [Hosting many matches](docs/hosting.md): placement, retirement, draining, status, durable publication, suspension
- [Graceful recovery and replay](docs/recovery.md)
- [WebRTC](docs/WEBRTC.md): home hosts, guests, channels and real-network probes
- [External simulations](docs/external-simulation.md): a simulation that is not written in Rust
- [Runtime measurements](docs/measurements.md) and the [benchmark suite](benchmarks/README.md)
- [Architecture decisions](docs/adr/) and the [roadmap](ROADMAP.md)

## Checks

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-targets --all-features
```

`control/`, `hosting/`, `recovery/` and `netem/` hold experiments that run the built binaries against each other over real sockets. `netem/` needs root and Linux network namespaces. [The CI workflow](.github/workflows/validate.yml) runs them all, together with the wasm32 checks and a release build.
