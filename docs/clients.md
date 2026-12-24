# Clients: routes, origins and the wasm client layer

## Browser contract

`browser` exposes the versioned browser-facing boundary without creating a second gameplay protocol. `BROWSER_PROTOCOL_CONTRACT` binds the route version to the existing command/snapshot protocol version, reliable-control format version, reconnect-token size, payload ceilings, snapshot fragment bound, and reliable command lane format (lane format version, header and ack sizes, one lane per connection) so browser clients can pin one explicit compatibility surface.

Hosted browser deployments can set `MatchHostWebTransportConfig::allowed_origins` to `Some(BrowserOriginAllowlist::new(["https://board.example"])?)`. The allowlist requires canonical HTTP(S) origins and rejects opaque/nonmatching headers before admission or reconnect fencing. Sessions without an Origin (native clients) are admitted either way, so native and browser players can share a match; `None` admits every origin. This is a browser boundary, not authentication; see [the origin decision](adr/0007-browser-origin-allowlists.md). For a local owner-only managed listener, set `MatchHostWebTransportConfig::bind_ip` to `Some(std::net::Ipv4Addr::LOCALHOST.into())`; `None` keeps the dedicated dual-stack wildcard bind.

Use `BrowserRoutePrefix` plus a validated `MatchId` to address a match. With a `/game` base path and match ID `uno_01`, the canonical paths are:

```text
/game/matches/uno_01
/game/matches/uno_01/reconnect/<32-hex-character-token>
```

`BrowserRoutePrefix::parse` fails closed for malformed owned routes and returns no match for unrelated paths. Match IDs keep the existing URL-safe 64-byte bound, and reconnect tokens continue to use the same rotating capability already enforced by the session runtime.

The single-match demo mode opts into this addressing when `GAME_SERVER_MATCH_ID` is set. `GAME_SERVER_SESSION_PATH` then means the browser route base path rather than the full session path. If `GAME_SERVER_MATCH_ID` is absent, the old exact-session-path behavior remains available for existing experiments. [Server configuration](configuration.md) lists every variable of the demo server.

## Rust/wasm clients

The default `transport` feature is the native host (tokio, wtransport, ring). A browser client built for `wasm32-unknown-unknown` turns it off and gets the client wire layer only:

```toml
game-server = { git = "https://github.com/moritzbrantner/game-server", default-features = false }
```

That keeps `protocol` (command/snapshot/fragment/welcome/ack codecs, `PROTOCOL_VERSION`), `reassembly::SnapshotReassembler`, `browser` (route prefixes, `MatchId`, reconnect paths, `BROWSER_PROTOCOL_CONTRACT`), `control` frames, `session::ReconnectToken`, and the `GameSimulation` trait with the demo world. Hosting, replay, recovery and serving need `transport`. The client brings its own WebTransport (for example the browser's `WebTransport` through JS or web-sys) and feeds its bytes through these codecs. CI checks this layer for wasm32.

The `browser-transport` feature adds `BrowserSession`, a ready-made browser WebTransport adapter. It binds the browser's `WebTransport` directly with `wasm-bindgen`, so no `--cfg=web_sys_unstable_apis` is needed:

```toml
game-server = { git = "https://github.com/moritzbrantner/game-server", default-features = false, features = ["browser-transport"] }
```

```rust
let prefix = BrowserRoutePrefix::new("/game")?;
let match_id = MatchId::new("alpha")?;
let url = format!("https://host.example:4433{}", prefix.match_path(&match_id));
// For a self-signed dev certificate pass its SHA-256; `None` needs a publicly trusted one.
let options = BrowserConnectOptions { server_certificate_hash: None };
let session = BrowserSession::connect(&url, options).await?; // resolves with the welcome
let welcome = session.welcome();
session.send_command(1, &command_payload)?;                    // unreliable datagram
let reply = session.control(b"ping").await?;                    // reliable bidirectional stream
// Every frame: drain reassembled snapshots and command rejections.
for snapshot in session.take_snapshots() { /* apply */ }
for rejection in session.take_rejections() { /* roll back */ }
if let Some(end) = session.end() {
    // Reconnect within the grace window with the token from the welcome.
    let token = ReconnectToken(welcome.reconnect_token);
    let url = format!("https://host.example:4433{}", prefix.reconnect_path(&match_id, token));
    let session = BrowserSession::connect(&url, options).await?;
}
```

Background tasks run on `wasm_bindgen_futures::spawn_local`; snapshot and rejection queues keep the newest 64 entries. Dropping the session closes it. Reliable command lanes are not wrapped yet.

Manual browser check: start the demo server as the [README](../README.md#run-the-demo-server) shows and connect a wasm page to `https://127.0.0.1:4433/game/matches/alpha` with `server_certificate_hash` set to the output of `openssl x509 -in cert.pem -outform der | openssl dgst -sha256`.
