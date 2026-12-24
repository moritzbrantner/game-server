# Server configuration

The `game-server` binary hosts the reference simulation. It reads these environment
variables once at the start (`src/bin/game-server/settings.rs`). A value that cannot be
used stops it with a message that names the variable.

| Variable | Default | Takes |
| --- | --- | --- |
| `GAME_SERVER_PORT` | `4433` | UDP port of the WebTransport listener |
| `GAME_SERVER_CERT_PEM` | `cert.pem` | TLS certificate chain file |
| `GAME_SERVER_KEY_PEM` | `key.pem` | TLS private key file |
| `GAME_SERVER_SESSION_PATH` | `/game` | The exact session path; the route base path if a match ID is set |
| `GAME_SERVER_MATCH_ID` | unset | Serves the one match at `<session path>/matches/<id>` |
| `GAME_SERVER_MATCH_IDS` | unset | Comma-separated match IDs: hosts all of them at `<session path>/matches/<id>` |
| `GAME_SERVER_STATUS_PORT` | `8080` | TCP port of the HTTP status surface, served with `GAME_SERVER_MATCH_IDS` |
| `GAME_SERVER_RECOVERY_PATH` | unset | Recovery file of the single match |
| `GAME_SERVER_RECOVERY_DIR` | unset | Recovery bundle directory of the hosted matches; needs `GAME_SERVER_MATCH_IDS` |
| `GAME_SERVER_DRAIN_GRACE_MS` | `500` | Milliseconds between the start of a drain and shutdown |

`GAME_SERVER_MATCH_IDS` excludes `GAME_SERVER_MATCH_ID` and `GAME_SERVER_RECOVERY_PATH`.

The library reads no environment variables. Games that host their own simulation fill in
`WebTransportConfig` or `MatchHostWebTransportConfig`; the latter also takes a bind address
and an origin allowlist.
