# Match-level trusted inputs

Status: accepted for MMORPG #1215 (owner decision 2026-12-03), extending
[ADR 0010](0010-trusted-host-inputs.md).

A game sometimes needs trusted server data that belongs to the whole match, not to
a player: MMORPG's caravan records the server's calendar day when it completes, so
the daily reward reset holds even when every enrolled player has logged out. Host
inputs (ADR 0010) cannot carry it: they need an admitted player and, through the
live host, that player's current connection epoch.

Add a second default-rejecting simulation callback, `apply_match_input(payload)`,
with `MatchRuntime::submit_match_input(payload)` and
`LiveMatchHost::submit_match_input(match_id, payload)`. They check drain, freeze,
retirement and (live) serving like host inputs, and the payload bound, but no
player or epoch. Accepted bytes are recorded at the current tick in order with
commands and host inputs; rejected ones are not recorded and must leave state
unchanged. Replay verification and recovery call the same callback. No client wire
route reaches it, and player host inputs keep their membership and epoch checks.

Replay version 6 adds kind 9 (payload length, bytes). Logs without match inputs keep
their oldest compatible encoding (a baseline still encodes as version 5); older
readers reject version 6. Payloads are private and omitted from debug output.

Games own the schema, the source of the data (a host timer, a wall clock read
outside the tick) and any idempotency. A suspended empty match (ADR 0013) is not in
memory and receives nothing; a game that needs unattended progress keeps the match
resident.
