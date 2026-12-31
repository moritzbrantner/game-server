# WebRTC negotiation off the host loop

Status: accepted for #135, extending [ADR 0015](0015-webrtc-session-channels.md).

The host loop owns the signaling socket, the lobby heartbeat, the managed-host poll
and shutdown. It used to answer each approved offer inline: it asked the setup
service for relay credentials and waited up to 20 seconds for ICE gathering. A
refused credential request ended hosting for every connected guest, and while one
answer was gathering no other guest was admitted, no heartbeat was sent, no
`participant-disconnected` was processed and shutdown was not observed.

## Decision

Each approved offer is answered in a task of its own, as approvals already are. The
task asks for the relay credentials, creates the peer connection and gathers the
answer under the existing 20-second bound. It returns the answer to the loop, which
sends it over the signaling socket and starts the peer task.

A failed or timed-out credential request or negotiation is logged and ends only that
guest's join. The signaling protocol has no message with which a host refuses an
offer, and this change adds none: the guest sees no answer and runs into its own
connection bound, as it already did after a failed negotiation.

One offer per participant is being answered at a time. A newer offer from the same
participant ends the older one the moment it arrives, before its approval: signaling
has no offer id, so the guest would take the answer to the offer it gave up for the
answer to the new one. This is the rule an approved offer already follows for the
participant's established connection, which it replaces. `participant-disconnected`
ends that participant's negotiation too.

An offer being answered holds the seat and the peer task it will take, so the bounds
of 16 connected guests and 32 peer tasks count connected guests and offers being
answered together. Shutdown, and every other end of the loop, aborts the offers
still being answered before the peers are closed.

## Consequences

Loss of the host's own signaling (a failed heartbeat or receive) still ends hosting,
as ADR 0015 decides. The wire protocol, the ticket and the admission exchange are
unchanged.

A guest that sends a second offer while its first one waits for the game's approval
is still answered for the first: approvals keep one request per participant and
ignore the later offer. Telling the offers apart needs an offer id in signaling.
