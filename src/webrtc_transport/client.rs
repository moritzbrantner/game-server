use super::peer::{self, Channels, Peer};
use super::{Lobby, Result, SIGNAL_ADAPTER, TICKET_BYTES, WebRtcError};
use crate::protocol::COMMAND_REJECTION_KIND;
use crate::{
    CommandRejectionFrame, ControlResponse, MatchId, ReconnectToken, ReliableCommandAck,
    SnapshotFrame, SnapshotReassembler, Welcome,
};
use serde_json::json;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

/// Covers the host's approval of the guest (up to a minute) and the negotiation after it.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(100);
const ACK_TIMEOUT: Duration = Duration::from_secs(10);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(5);

/// Selected-path observations only; no SDP, addresses or ICE credentials.
#[derive(Clone, Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionMetrics {
    pub relayed: Option<bool>,
    pub ice_rtt_ms: Option<f64>,
    pub packets_sent: u64,
    pub packets_received: u64,
    pub bytes_sent: u64,
    pub bytes_received: u64,
    pub discarded_packets_on_send: u32,
}

/// Native guest session. Only the public lobby/match ids belong in an invite.
/// The owning application keeps this object in memory and serializes receives
/// on each channel. Session/command and realtime channels remain independent.
pub struct WebRtcClient {
    lobby: Lobby,
    peer: Peer,
    channels: Channels,
    welcome: Welcome,
    match_id: MatchId,
    bind_ip: String,
    relay_only: bool,
    reassembler: SnapshotReassembler,
    rejections: VecDeque<CommandRejectionFrame>,
    authorization: Vec<u8>,
    content_requested: bool,
    content: Option<super::WebRtcContentClient>,
}

impl WebRtcClient {
    /// Connect using a guest lobby participant. `relay_only` is an explicit
    /// diagnostic option; normal connections prefer direct ICE with TURN fallback.
    pub async fn connect(
        lobby: Lobby,
        match_id: MatchId,
        bind_ip: &str,
        relay_only: bool,
    ) -> Result<Self> {
        Self::connect_with_authorization(lobby, match_id, bind_ip, relay_only, Vec::new()).await
    }

    /// Carries an opaque bounded game proof to the host's game-owned authorizer.
    /// The proof stays in memory and is retained for same-participant reconnect.
    pub async fn connect_with_authorization(
        lobby: Lobby,
        match_id: MatchId,
        bind_ip: &str,
        relay_only: bool,
        authorization: Vec<u8>,
    ) -> Result<Self> {
        Self::connect_optional_content(lobby, match_id, bind_ip, relay_only, authorization, false)
            .await
    }

    /// Opts into channel 3 if the host supplies a content service.
    pub async fn connect_with_content_authorization(
        lobby: Lobby,
        match_id: MatchId,
        bind_ip: &str,
        relay_only: bool,
        authorization: Vec<u8>,
    ) -> Result<Self> {
        Self::connect_optional_content(lobby, match_id, bind_ip, relay_only, authorization, true)
            .await
    }

    async fn connect_optional_content(
        lobby: Lobby,
        match_id: MatchId,
        bind_ip: &str,
        relay_only: bool,
        authorization: Vec<u8>,
        content_requested: bool,
    ) -> Result<Self> {
        if authorization.len() > super::MAX_AUTHORIZATION_BYTES {
            return Err(WebRtcError("game authorization exceeds limit"));
        }
        timeout(
            CONNECT_TIMEOUT,
            Self::negotiate(
                lobby,
                match_id,
                bind_ip.to_owned(),
                relay_only,
                None,
                authorization,
                content_requested,
            ),
        )
        .await
        .map_err(|_| WebRtcError("guest connection timed out"))?
    }

    async fn negotiate(
        mut lobby: Lobby,
        match_id: MatchId,
        bind_ip: String,
        relay_only: bool,
        reconnect: Option<ReconnectToken>,
        authorization: Vec<u8>,
        content_requested: bool,
    ) -> Result<Self> {
        if lobby.participant_id() == lobby.host_participant_id() {
            return Err(WebRtcError("guest needs its own lobby participant"));
        }
        let mut peer =
            Peer::new(lobby.turn_source().servers().await?, relay_only, &bind_ip).await?;
        let mut channels = peer.create_channels().await?;
        let offer = peer.local_description(true).await?;
        let host = lobby.host_participant_id().to_owned();
        lobby.signal(&host,json!({"adapter":SIGNAL_ADAPTER,"kind":"offer","matchId":match_id.as_str(),"description":offer,"authorization":authorization,"contentVersion":if content_requested {Some(1)} else {None}})).await?;
        let ticket = loop {
            let event = lobby.receive().await?;
            if event["type"] == "error" {
                return Err(WebRtcError("setup rejected guest signaling"));
            }
            if event["type"] != "signal" || event["from"] != host {
                continue;
            }
            let payload = &event["payload"];
            if payload["adapter"] != SIGNAL_ADAPTER
                || payload["matchId"] != match_id.as_str()
                || payload["kind"] != "answer"
            {
                continue;
            }
            let ticket: [u8; TICKET_BYTES] = serde_json::from_value(payload["ticket"].clone())?;
            if content_requested && payload["contentVersion"] == 1 {
                channels.content = Some(peer.create_content_channel().await?);
            }
            peer.pc
                .set_remote_description(serde_json::from_value(payload["description"].clone())?)
                .await?;
            break ticket;
        };
        peer::opened(&channels.session).await?;
        peer::opened(&channels.commands).await?;
        peer::opened(&channels.realtime).await?;
        let ready = peer::receive(&channels.session, super::ADMISSION_READY.len()).await?;
        if ready != super::ADMISSION_READY {
            return Err(WebRtcError("invalid admission readiness marker"));
        }
        let mut admission = ticket.to_vec();
        if let Some(token) = reconnect {
            admission.extend_from_slice(&token.0);
        }
        peer::send(&channels.session, &admission).await?;
        let welcome =
            crate::decode_welcome(&peer::receive(&channels.session, crate::WELCOME_BYTES).await?)
                .map_err(|_| WebRtcError("invalid authoritative welcome"))?;
        peer::send(&channels.commands, &crate::encode_command_lane_header()).await?;
        let content = channels.content.as_ref().map(|channel| {
            super::WebRtcContentClient::new(Arc::clone(channel), Arc::clone(&peer.pc))
        });
        Ok(Self {
            lobby,
            peer,
            channels,
            welcome,
            match_id,
            bind_ip,
            relay_only,
            reassembler: SnapshotReassembler::new(),
            rejections: VecDeque::new(),
            authorization,
            content_requested,
            content,
        })
    }

    /// Obtain an independent handle so content never monopolizes gameplay receives.
    pub fn content_client(&self) -> Option<super::WebRtcContentClient> {
        self.content.clone()
    }

    pub fn welcome(&self) -> &Welcome {
        &self.welcome
    }

    pub async fn send_intent(&self, sequence: u32, payload: &[u8]) -> Result<()> {
        let frame =
            crate::encode_command(sequence, payload).map_err(|_| WebRtcError("invalid intent"))?;
        // Latest-wins input never waits for the reliable lane or a full send queue.
        peer::try_send(&self.channels.realtime, &frame).await
    }

    /// Send one one-shot command and wait for the existing lane acknowledgement.
    /// Resend an unacknowledged sequence after reconnect; the runtime deduplicates it.
    pub async fn command(&mut self, sequence: u32, payload: &[u8]) -> Result<ReliableCommandAck> {
        let frame = crate::encode_command(sequence, payload)
            .map_err(|_| WebRtcError("invalid reliable command"))?;
        peer::send(&self.channels.commands, &frame).await?;
        let bytes = timeout(
            ACK_TIMEOUT,
            peer::receive(&self.channels.commands, crate::RELIABLE_COMMAND_ACK_BYTES),
        )
        .await
        .map_err(|_| WebRtcError("command acknowledgement timed out"))??;
        let ack = crate::decode_reliable_command_ack(&bytes)
            .map_err(|_| WebRtcError("invalid command acknowledgement"))?;
        if ack.sequence != sequence {
            return Err(WebRtcError("unexpected command acknowledgement"));
        }
        Ok(ack)
    }

    pub async fn snapshot(&mut self) -> Result<SnapshotFrame> {
        loop {
            let frame = peer::receive(&self.channels.realtime, peer::DATAGRAM_BUDGET).await?;
            if let Some(snapshot) = self
                .reassembler
                .accept(&frame)
                .map_err(|_| WebRtcError("invalid snapshot datagram"))?
            {
                return Ok(snapshot);
            }
        }
    }

    /// One control exchange at a time on the native client; the server separately
    /// bounds exchanges and handler execution and rechecks connection fencing.
    pub async fn control(&mut self, payload: &[u8]) -> Result<ControlResponse> {
        let frame = crate::encode_control_request(payload)
            .map_err(|_| WebRtcError("invalid control request"))?;
        let exchange = async {
            peer::send(&self.channels.session, &frame).await?;
            loop {
                let response = peer::receive(&self.channels.session, peer::RELIABLE_LIMIT).await?;
                if response.get(1) == Some(&COMMAND_REJECTION_KIND) {
                    if self.rejections.len() >= 32 {
                        return Err(WebRtcError("command rejection queue full"));
                    }
                    self.rejections.push_back(
                        crate::decode_command_rejection(&response)
                            .map_err(|_| WebRtcError("invalid command rejection"))?,
                    );
                    continue;
                }
                return crate::decode_control_response(&response)
                    .map_err(|_| WebRtcError("invalid control response"));
            }
        };
        let result = timeout(CONTROL_TIMEOUT, exchange)
            .await
            .unwrap_or(Err(WebRtcError("control response timed out")));
        if result.is_err() {
            // This channel has no exchange ids. A delayed response must never be
            // mistaken for a later economic/control operation after a timeout.
            self.peer.pc.close().await?;
        }
        result
    }

    pub fn pop_command_rejection(&mut self) -> Option<CommandRejectionFrame> {
        self.rejections.pop_front()
    }

    pub async fn command_rejection(&mut self) -> Result<CommandRejectionFrame> {
        if let Some(rejection) = self.pop_command_rejection() {
            return Ok(rejection);
        }
        let frame = peer::receive(
            &self.channels.session,
            crate::MAX_COMMAND_REJECTION_PAYLOAD_BYTES + crate::COMMAND_REJECTION_HEADER_BYTES,
        )
        .await?;
        crate::decode_command_rejection(&frame)
            .map_err(|_| WebRtcError("invalid command rejection"))
    }

    /// Replace the transport while preserving the fenced runtime session and lane
    /// watermarks. The setup participant capability remains in this object only.
    pub async fn reconnect(self) -> Result<Self> {
        let token = ReconnectToken(self.welcome.reconnect_token);
        self.peer.pc.close().await?;
        timeout(
            CONNECT_TIMEOUT,
            Self::negotiate(
                self.lobby,
                self.match_id,
                self.bind_ip,
                self.relay_only,
                Some(token),
                self.authorization,
                self.content_requested,
            ),
        )
        .await
        .map_err(|_| WebRtcError("reconnect timed out"))?
    }

    /// Interrupt transport while retaining the participant and reconnect token.
    /// A later consuming `reconnect` resumes this same fenced runtime session.
    pub async fn disconnect(&self) -> Result<()> {
        self.peer.pc.close().await.map_err(Into::into)
    }

    pub async fn close(self) -> Result<()> {
        self.peer.pc.close().await.map_err(Into::into)
    }

    pub async fn metrics(&self) -> ConnectionMetrics {
        use webrtc::peer_connection::{RTCIceCandidateType, RTCStatsReportEntry as Entry};
        let report = self
            .peer
            .pc
            .get_stats(
                std::time::Instant::now(),
                webrtc::peer_connection::StatsSelector::None,
            )
            .await;
        let mut metrics = ConnectionMetrics::default();
        for entry in report.iter() {
            if let Entry::Transport(transport) = entry
                && let Some(Entry::IceCandidatePair(pair)) =
                    report.get(&transport.selected_candidate_pair_id)
            {
                metrics.ice_rtt_ms = Some(pair.current_round_trip_time * 1000.0);
                metrics.packets_sent = pair.packets_sent;
                metrics.packets_received = pair.packets_received;
                metrics.bytes_sent = pair.bytes_sent;
                metrics.bytes_received = pair.bytes_received;
                metrics.discarded_packets_on_send = pair.packets_discarded_on_send;
                // The provider's pair entries use raw candidate ids, while its
                // candidate report entries prefix them with the endpoint role.
                let local = report.get(&pair.local_candidate_id).or_else(|| {
                    report.get(&format!("RTCLocalIceCandidate_{}", pair.local_candidate_id))
                });
                let remote = report.get(&pair.remote_candidate_id).or_else(|| {
                    report.get(&format!(
                        "RTCRemoteIceCandidate_{}",
                        pair.remote_candidate_id
                    ))
                });
                let local_relay = match local {
                    Some(Entry::LocalCandidate(candidate)) => {
                        Some(candidate.candidate_type == RTCIceCandidateType::Relay)
                    }
                    _ => None,
                };
                let remote_relay = match remote {
                    Some(Entry::RemoteCandidate(candidate)) => {
                        Some(candidate.candidate_type == RTCIceCandidateType::Relay)
                    }
                    _ => None,
                };
                metrics.relayed = if local_relay == Some(true) || remote_relay == Some(true) {
                    Some(true)
                } else if local_relay == Some(false) && remote_relay == Some(false) {
                    Some(false)
                } else {
                    None
                };
            }
        }
        metrics
    }
}
