use std::fmt;

pub const PROTOCOL_VERSION: u8 = 3;
pub const COMMAND_HEADER_BYTES: usize = 8;
pub const COMMAND_REJECTION_HEADER_BYTES: usize = 8;
pub const MAX_COMMAND_REJECTION_PAYLOAD_BYTES: usize = 1024;
pub const SNAPSHOT_HEADER_BYTES: usize = 20;
pub const RECONNECT_TOKEN_BYTES: usize = 16;
pub const WELCOME_BYTES: usize = 46;
pub const MAX_COMMAND_PAYLOAD_BYTES: usize = 1024;
pub const MAX_SNAPSHOT_PAYLOAD_BYTES: usize = u16::MAX as usize;
/// Largest encoded snapshot frame: the snapshot header plus the maximum payload.
pub const MAX_SNAPSHOT_FRAME_BYTES: usize = SNAPSHOT_HEADER_BYTES + MAX_SNAPSHOT_PAYLOAD_BYTES;
pub const SNAPSHOT_FRAGMENT_HEADER_BYTES: usize = 14;
/// Hard upper bound on the fragments that carry one snapshot frame.
///
/// Any datagram budget of at least [`MIN_FRAGMENTED_DATAGRAM_BYTES`] can carry
/// the largest legal snapshot frame within this bound.
pub const MAX_SNAPSHOT_FRAGMENTS: usize = 64;
/// Smallest datagram budget that can carry every legal snapshot frame.
pub const MIN_FRAGMENTED_DATAGRAM_BYTES: usize =
    SNAPSHOT_FRAGMENT_HEADER_BYTES + MAX_SNAPSHOT_FRAME_BYTES.div_ceil(MAX_SNAPSHOT_FRAGMENTS);

/// Version of the reliable command lane: its stream header and ack frame.
pub const COMMAND_LANE_FORMAT_VERSION: u8 = 1;
/// Exact size of the header that opens a reliable command lane stream.
pub const COMMAND_LANE_HEADER_BYTES: usize = 6;
/// A connection may open at most this many reliable command lanes over its lifetime.
pub const MAX_COMMAND_LANES_PER_CONNECTION: usize = 1;
/// Exact size of one reliable command acknowledgement frame.
pub const RELIABLE_COMMAND_ACK_BYTES: usize = 7;

/// First bytes of a reliable command lane stream; control streams start with `GSCT`.
pub(crate) const COMMAND_LANE_MAGIC: &[u8; 4] = b"GSCL";
const COMMAND_KIND: u8 = 1;
pub(crate) const COMMAND_REJECTION_KIND: u8 = 5;
const RELIABLE_COMMAND_ACK_KIND: u8 = 6;
const ACK_APPLIED: u8 = 1;
const ACK_DUPLICATE: u8 = 2;
const ACK_REJECTED: u8 = 3;
const SNAPSHOT_KIND: u8 = 2;
const WELCOME_KIND: u8 = 3;
pub(crate) const SNAPSHOT_FRAGMENT_KIND: u8 = 4;
const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

pub type PlayerId = u32;

/// The path a game command took into the authoritative runtime.
///
/// Each lane keeps its own per-player sequence watermark. Datagram commands are
/// best-effort latest-wins input; reliable commands arrive in order on the
/// connection's command lane stream and are acknowledged one by one.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub enum CommandLane {
    Datagram,
    Reliable,
}

/// Outcome reported for one reliable-lane command frame.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReliableCommandOutcome {
    /// The command was applied and admitted to replay.
    Applied,
    /// The sequence is at or below the reliable watermark; it was applied before.
    Duplicate,
    /// The simulation privately rejected the command. Neither the sequence nor replay
    /// admission was consumed, so the same sequence may be sent again later.
    Rejected,
}

/// Fixed-size acknowledgement for one reliable-lane command frame.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReliableCommandAck {
    pub sequence: u32,
    pub outcome: ReliableCommandOutcome,
}

#[derive(Clone, PartialEq, Eq)]
pub struct CommandFrame {
    pub sequence: u32,
    pub payload: Vec<u8>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct CommandRejectionFrame {
    pub sequence: u32,
    pub payload: Vec<u8>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct SnapshotFrame {
    pub tick: u64,
    pub state_hash: u64,
    pub payload: Vec<u8>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Welcome {
    pub player_id: PlayerId,
    pub tick_hz: u16,
    pub max_players: u16,
    pub current_tick: u64,
    pub connection_epoch: u32,
    pub reconnect_token: [u8; RECONNECT_TOKEN_BYTES],
    pub reconnect_grace_ticks: u64,
}

/// One piece of an encoded snapshot frame that exceeded the datagram budget.
///
/// Concatenating the chunks of fragments `0..count` for one tick yields the
/// exact bytes of a normal encoded snapshot frame.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SnapshotFragment<'a> {
    pub tick: u64,
    pub index: u8,
    pub count: u8,
    pub chunk: &'a [u8],
}

/// A server-to-client realtime datagram: a whole snapshot or one fragment of one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapshotDatagram<'a> {
    Snapshot(SnapshotFrame),
    Fragment(SnapshotFragment<'a>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProtocolError {
    IncorrectLength { expected: usize, actual: usize },
    UnsupportedVersion(u8),
    UnexpectedKind(u8),
    InvalidSequence,
    PayloadTooLarge { maximum: usize, actual: usize },
    InvalidStateHash { expected: u64, actual: u64 },
    DatagramBudgetTooSmall { minimum: usize, actual: usize },
    TooManyFragments { maximum: usize, required: usize },
    InvalidFragmentCount(u8),
    InvalidFragmentIndex { index: u8, count: u8 },
    EmptyFragment,
    InconsistentFragment { tick: u64 },
    InvalidCommandLaneHeader,
    InvalidAckOutcome(u8),
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IncorrectLength { expected, actual } => {
                write!(formatter, "expected {expected} bytes, received {actual}")
            }
            Self::UnsupportedVersion(version) => {
                write!(formatter, "unsupported protocol version {version}")
            }
            Self::UnexpectedKind(kind) => write!(formatter, "unexpected frame kind {kind}"),
            Self::InvalidSequence => write!(formatter, "command sequence must be non-zero"),
            Self::PayloadTooLarge { maximum, actual } => {
                write!(formatter, "payload size {actual} exceeds maximum {maximum}")
            }
            Self::InvalidStateHash { expected, actual } => write!(
                formatter,
                "snapshot hash mismatch: expected {expected:#018x}, got {actual:#018x}"
            ),
            Self::DatagramBudgetTooSmall { minimum, actual } => write!(
                formatter,
                "datagram budget {actual} is below the fragment minimum {minimum}"
            ),
            Self::TooManyFragments { maximum, required } => write!(
                formatter,
                "snapshot requires {required} fragments, exceeding maximum {maximum}"
            ),
            Self::InvalidFragmentCount(count) => write!(
                formatter,
                "snapshot fragment count {count} is outside 1..={MAX_SNAPSHOT_FRAGMENTS}"
            ),
            Self::InvalidFragmentIndex { index, count } => write!(
                formatter,
                "snapshot fragment index {index} is outside fragment count {count}"
            ),
            Self::EmptyFragment => write!(formatter, "snapshot fragment carries no bytes"),
            Self::InconsistentFragment { tick } => write!(
                formatter,
                "snapshot fragments for tick {tick} are inconsistent"
            ),
            Self::InvalidCommandLaneHeader => {
                write!(formatter, "invalid reliable command lane header")
            }
            Self::InvalidAckOutcome(outcome) => {
                write!(formatter, "unknown reliable command ack outcome {outcome}")
            }
        }
    }
}

impl std::error::Error for ProtocolError {}

pub fn encode_command(sequence: u32, payload: &[u8]) -> Result<Vec<u8>, ProtocolError> {
    encode_sequenced(COMMAND_KIND, sequence, payload, MAX_COMMAND_PAYLOAD_BYTES)
}

pub fn encode_command_rejection(sequence: u32, payload: &[u8]) -> Result<Vec<u8>, ProtocolError> {
    encode_sequenced(
        COMMAND_REJECTION_KIND,
        sequence,
        payload,
        MAX_COMMAND_REJECTION_PAYLOAD_BYTES,
    )
}

fn encode_sequenced(
    kind: u8,
    sequence: u32,
    payload: &[u8],
    maximum: usize,
) -> Result<Vec<u8>, ProtocolError> {
    if sequence == 0 {
        return Err(ProtocolError::InvalidSequence);
    }
    if payload.len() > maximum {
        return Err(ProtocolError::PayloadTooLarge {
            maximum,
            actual: payload.len(),
        });
    }
    let payload_len = u16::try_from(payload.len()).map_err(|_| ProtocolError::PayloadTooLarge {
        maximum,
        actual: payload.len(),
    })?;
    let mut bytes = Vec::with_capacity(COMMAND_HEADER_BYTES + payload.len());
    bytes.push(PROTOCOL_VERSION);
    bytes.push(kind);
    bytes.extend_from_slice(&sequence.to_be_bytes());
    bytes.extend_from_slice(&payload_len.to_be_bytes());
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

pub fn decode_command(bytes: &[u8]) -> Result<CommandFrame, ProtocolError> {
    let (sequence, payload) = decode_sequenced(bytes, COMMAND_KIND, MAX_COMMAND_PAYLOAD_BYTES)?;
    Ok(CommandFrame { sequence, payload })
}

pub fn decode_command_rejection(bytes: &[u8]) -> Result<CommandRejectionFrame, ProtocolError> {
    let (sequence, payload) = decode_sequenced(
        bytes,
        COMMAND_REJECTION_KIND,
        MAX_COMMAND_REJECTION_PAYLOAD_BYTES,
    )?;
    Ok(CommandRejectionFrame { sequence, payload })
}

fn decode_sequenced(
    bytes: &[u8],
    kind: u8,
    maximum: usize,
) -> Result<(u32, Vec<u8>), ProtocolError> {
    if bytes.len() < COMMAND_HEADER_BYTES {
        return Err(ProtocolError::IncorrectLength {
            expected: COMMAND_HEADER_BYTES,
            actual: bytes.len(),
        });
    }
    require_header(bytes, kind)?;
    let sequence = u32::from_be_bytes(field(bytes, 2)?);
    if sequence == 0 {
        return Err(ProtocolError::InvalidSequence);
    }
    let payload_len = usize::from(u16::from_be_bytes(field(bytes, 6)?));
    if payload_len > maximum {
        return Err(ProtocolError::PayloadTooLarge {
            maximum,
            actual: payload_len,
        });
    }
    require_length(bytes, COMMAND_HEADER_BYTES + payload_len)?;
    Ok((sequence, bytes[COMMAND_HEADER_BYTES..].to_vec()))
}

/// The constant header a client writes first on its reliable command lane stream:
/// `GSCL`, the lane format version and the game protocol version of the command
/// frames that follow.
pub fn encode_command_lane_header() -> [u8; COMMAND_LANE_HEADER_BYTES] {
    let mut header = [0_u8; COMMAND_LANE_HEADER_BYTES];
    header[..COMMAND_LANE_MAGIC.len()].copy_from_slice(COMMAND_LANE_MAGIC);
    header[4] = COMMAND_LANE_FORMAT_VERSION;
    header[5] = PROTOCOL_VERSION;
    header
}

/// Accepts exactly the bytes of [`encode_command_lane_header`].
pub fn decode_command_lane_header(bytes: &[u8]) -> Result<(), ProtocolError> {
    require_length(bytes, COMMAND_LANE_HEADER_BYTES)?;
    if bytes[..COMMAND_LANE_MAGIC.len()] != COMMAND_LANE_MAGIC[..] {
        return Err(ProtocolError::InvalidCommandLaneHeader);
    }
    if bytes[4] != COMMAND_LANE_FORMAT_VERSION {
        return Err(ProtocolError::UnsupportedVersion(bytes[4]));
    }
    if bytes[5] != PROTOCOL_VERSION {
        return Err(ProtocolError::UnsupportedVersion(bytes[5]));
    }
    Ok(())
}

/// Encodes one ack frame: game protocol version, kind 6, big-endian u32 sequence,
/// outcome byte (1 applied, 2 duplicate, 3 rejected).
pub fn encode_reliable_command_ack(ack: ReliableCommandAck) -> Result<Vec<u8>, ProtocolError> {
    if ack.sequence == 0 {
        return Err(ProtocolError::InvalidSequence);
    }
    let mut bytes = Vec::with_capacity(RELIABLE_COMMAND_ACK_BYTES);
    bytes.push(PROTOCOL_VERSION);
    bytes.push(RELIABLE_COMMAND_ACK_KIND);
    bytes.extend_from_slice(&ack.sequence.to_be_bytes());
    bytes.push(match ack.outcome {
        ReliableCommandOutcome::Applied => ACK_APPLIED,
        ReliableCommandOutcome::Duplicate => ACK_DUPLICATE,
        ReliableCommandOutcome::Rejected => ACK_REJECTED,
    });
    Ok(bytes)
}

/// Decodes exactly one canonical ack frame.
pub fn decode_reliable_command_ack(bytes: &[u8]) -> Result<ReliableCommandAck, ProtocolError> {
    require_length(bytes, RELIABLE_COMMAND_ACK_BYTES)?;
    require_header(bytes, RELIABLE_COMMAND_ACK_KIND)?;
    let sequence = u32::from_be_bytes(field(bytes, 2)?);
    if sequence == 0 {
        return Err(ProtocolError::InvalidSequence);
    }
    let outcome = match bytes[6] {
        ACK_APPLIED => ReliableCommandOutcome::Applied,
        ACK_DUPLICATE => ReliableCommandOutcome::Duplicate,
        ACK_REJECTED => ReliableCommandOutcome::Rejected,
        other => return Err(ProtocolError::InvalidAckOutcome(other)),
    };
    Ok(ReliableCommandAck { sequence, outcome })
}

/// Checks a command frame header before its payload is read: version, kind,
/// non-zero sequence and the declared payload bound. Returns the declared length.
#[cfg(feature = "transport")]
pub(crate) fn command_frame_payload_len(
    header: &[u8; COMMAND_HEADER_BYTES],
) -> Result<usize, ProtocolError> {
    require_header(header, COMMAND_KIND)?;
    if u32::from_be_bytes(field(header, 2)?) == 0 {
        return Err(ProtocolError::InvalidSequence);
    }
    let payload_len = usize::from(u16::from_be_bytes(field(header, 6)?));
    if payload_len > MAX_COMMAND_PAYLOAD_BYTES {
        return Err(ProtocolError::PayloadTooLarge {
            maximum: MAX_COMMAND_PAYLOAD_BYTES,
            actual: payload_len,
        });
    }
    Ok(payload_len)
}

pub fn encode_snapshot(snapshot: &SnapshotFrame) -> Result<Vec<u8>, ProtocolError> {
    if snapshot.payload.len() > MAX_SNAPSHOT_PAYLOAD_BYTES {
        return Err(ProtocolError::PayloadTooLarge {
            maximum: MAX_SNAPSHOT_PAYLOAD_BYTES,
            actual: snapshot.payload.len(),
        });
    }
    let expected_hash = snapshot_hash(snapshot.tick, &snapshot.payload);
    if snapshot.state_hash != expected_hash {
        return Err(ProtocolError::InvalidStateHash {
            expected: expected_hash,
            actual: snapshot.state_hash,
        });
    }
    let payload_len =
        u16::try_from(snapshot.payload.len()).map_err(|_| ProtocolError::PayloadTooLarge {
            maximum: MAX_SNAPSHOT_PAYLOAD_BYTES,
            actual: snapshot.payload.len(),
        })?;
    let mut bytes = Vec::with_capacity(SNAPSHOT_HEADER_BYTES + snapshot.payload.len());
    bytes.push(PROTOCOL_VERSION);
    bytes.push(SNAPSHOT_KIND);
    bytes.extend_from_slice(&snapshot.tick.to_be_bytes());
    bytes.extend_from_slice(&snapshot.state_hash.to_be_bytes());
    bytes.extend_from_slice(&payload_len.to_be_bytes());
    bytes.extend_from_slice(&snapshot.payload);
    Ok(bytes)
}

pub fn decode_snapshot(bytes: &[u8]) -> Result<SnapshotFrame, ProtocolError> {
    let (tick, state_hash) = verify_snapshot_frame(bytes)?;
    Ok(SnapshotFrame {
        tick,
        state_hash,
        payload: bytes[SNAPSHOT_HEADER_BYTES..].to_vec(),
    })
}

/// Decodes an owned snapshot frame, reusing its allocation for the payload.
pub(crate) fn decode_snapshot_owned(mut bytes: Vec<u8>) -> Result<SnapshotFrame, ProtocolError> {
    let (tick, state_hash) = verify_snapshot_frame(&bytes)?;
    bytes.drain(..SNAPSHOT_HEADER_BYTES);
    Ok(SnapshotFrame {
        tick,
        state_hash,
        payload: bytes,
    })
}

fn verify_snapshot_frame(bytes: &[u8]) -> Result<(u64, u64), ProtocolError> {
    let tick = snapshot_frame_tick(bytes)?;
    let state_hash = u64::from_be_bytes(field(bytes, 10)?);
    let expected_hash = snapshot_hash(tick, &bytes[SNAPSHOT_HEADER_BYTES..]);
    if expected_hash != state_hash {
        return Err(ProtocolError::InvalidStateHash {
            expected: expected_hash,
            actual: state_hash,
        });
    }
    Ok((tick, state_hash))
}

/// Checks the snapshot frame header and exact length, without the hash, and returns its tick.
pub(crate) fn snapshot_frame_tick(bytes: &[u8]) -> Result<u64, ProtocolError> {
    if bytes.len() < SNAPSHOT_HEADER_BYTES {
        return Err(ProtocolError::IncorrectLength {
            expected: SNAPSHOT_HEADER_BYTES,
            actual: bytes.len(),
        });
    }
    require_header(bytes, SNAPSHOT_KIND)?;
    let tick = u64::from_be_bytes(field(bytes, 2)?);
    let payload_len = usize::from(u16::from_be_bytes(field(bytes, 18)?));
    require_length(bytes, SNAPSHOT_HEADER_BYTES + payload_len)?;
    Ok(tick)
}

/// Splits one encoded snapshot frame into fragment datagrams of at most
/// `max_datagram_size` bytes each.
///
/// Callers send a frame that already fits the budget unchanged; this function
/// is for frames that do not. Every fragment except the last carries a full
/// chunk. The snapshot hash is not recomputed here: receivers verify it after
/// reassembly through [`decode_snapshot`].
pub fn encode_snapshot_fragments(
    frame: &[u8],
    max_datagram_size: usize,
) -> Result<Vec<Vec<u8>>, ProtocolError> {
    let tick = snapshot_frame_tick(frame)?;
    let chunk_capacity = max_datagram_size
        .checked_sub(SNAPSHOT_FRAGMENT_HEADER_BYTES)
        .filter(|capacity| *capacity > 0)
        .ok_or(ProtocolError::DatagramBudgetTooSmall {
            minimum: SNAPSHOT_FRAGMENT_HEADER_BYTES + 1,
            actual: max_datagram_size,
        })?
        .min(usize::from(u16::MAX));
    let required = frame.len().div_ceil(chunk_capacity);
    if required > MAX_SNAPSHOT_FRAGMENTS {
        return Err(ProtocolError::TooManyFragments {
            maximum: MAX_SNAPSHOT_FRAGMENTS,
            required,
        });
    }
    let too_many = ProtocolError::TooManyFragments {
        maximum: MAX_SNAPSHOT_FRAGMENTS,
        required,
    };
    let count = u8::try_from(required).map_err(|_| too_many.clone())?;
    frame
        .chunks(chunk_capacity)
        .enumerate()
        .map(|(index, chunk)| {
            let index = u8::try_from(index).map_err(|_| too_many.clone())?;
            // `chunk_capacity` is capped at `u16::MAX` above.
            let chunk_len = u16::try_from(chunk.len()).map_err(|_| too_many.clone())?;
            let mut bytes = Vec::with_capacity(SNAPSHOT_FRAGMENT_HEADER_BYTES + chunk.len());
            bytes.push(PROTOCOL_VERSION);
            bytes.push(SNAPSHOT_FRAGMENT_KIND);
            bytes.extend_from_slice(&tick.to_be_bytes());
            bytes.push(index);
            bytes.push(count);
            bytes.extend_from_slice(&chunk_len.to_be_bytes());
            bytes.extend_from_slice(chunk);
            Ok(bytes)
        })
        .collect()
}

/// Decodes the header of one snapshot fragment datagram and borrows its chunk.
pub fn decode_snapshot_fragment(bytes: &[u8]) -> Result<SnapshotFragment<'_>, ProtocolError> {
    if bytes.len() < SNAPSHOT_FRAGMENT_HEADER_BYTES {
        return Err(ProtocolError::IncorrectLength {
            expected: SNAPSHOT_FRAGMENT_HEADER_BYTES,
            actual: bytes.len(),
        });
    }
    require_header(bytes, SNAPSHOT_FRAGMENT_KIND)?;
    let tick = u64::from_be_bytes(field(bytes, 2)?);
    let index = bytes[10];
    let count = bytes[11];
    if count == 0 || usize::from(count) > MAX_SNAPSHOT_FRAGMENTS {
        return Err(ProtocolError::InvalidFragmentCount(count));
    }
    if index >= count {
        return Err(ProtocolError::InvalidFragmentIndex { index, count });
    }
    let chunk_len = usize::from(u16::from_be_bytes(field(bytes, 12)?));
    if chunk_len == 0 {
        return Err(ProtocolError::EmptyFragment);
    }
    require_length(bytes, SNAPSHOT_FRAGMENT_HEADER_BYTES + chunk_len)?;
    Ok(SnapshotFragment {
        tick,
        index,
        count,
        chunk: &bytes[SNAPSHOT_FRAGMENT_HEADER_BYTES..],
    })
}

/// Classifies and decodes one server-to-client realtime datagram.
///
/// Whole snapshots are fully verified, including their state hash. Fragments
/// are header-checked only; use [`crate::SnapshotReassembler`] to combine and
/// verify them.
pub fn decode_snapshot_datagram(bytes: &[u8]) -> Result<SnapshotDatagram<'_>, ProtocolError> {
    if bytes.get(1) == Some(&SNAPSHOT_FRAGMENT_KIND) {
        decode_snapshot_fragment(bytes).map(SnapshotDatagram::Fragment)
    } else {
        decode_snapshot(bytes).map(SnapshotDatagram::Snapshot)
    }
}

pub fn encode_welcome(welcome: Welcome) -> [u8; WELCOME_BYTES] {
    let mut bytes = [0_u8; WELCOME_BYTES];
    bytes[0] = PROTOCOL_VERSION;
    bytes[1] = WELCOME_KIND;
    bytes[2..6].copy_from_slice(&welcome.player_id.to_be_bytes());
    bytes[6..8].copy_from_slice(&welcome.tick_hz.to_be_bytes());
    bytes[8..10].copy_from_slice(&welcome.max_players.to_be_bytes());
    bytes[10..18].copy_from_slice(&welcome.current_tick.to_be_bytes());
    bytes[18..22].copy_from_slice(&welcome.connection_epoch.to_be_bytes());
    bytes[22..38].copy_from_slice(&welcome.reconnect_token);
    bytes[38..46].copy_from_slice(&welcome.reconnect_grace_ticks.to_be_bytes());
    bytes
}

pub fn decode_welcome(bytes: &[u8]) -> Result<Welcome, ProtocolError> {
    require_length(bytes, WELCOME_BYTES)?;
    require_header(bytes, WELCOME_KIND)?;
    Ok(Welcome {
        player_id: u32::from_be_bytes(field(bytes, 2)?),
        tick_hz: u16::from_be_bytes(field(bytes, 6)?),
        max_players: u16::from_be_bytes(field(bytes, 8)?),
        current_tick: u64::from_be_bytes(field(bytes, 10)?),
        connection_epoch: u32::from_be_bytes(field(bytes, 18)?),
        reconnect_token: field(bytes, 22)?,
        reconnect_grace_ticks: u64::from_be_bytes(field(bytes, 38)?),
    })
}

pub fn snapshot_hash(tick: u64, payload: &[u8]) -> u64 {
    let mut hash = FNV_OFFSET_BASIS;
    hash = fnv_update(hash, &tick.to_be_bytes());
    hash = fnv_update(hash, &(payload.len() as u64).to_be_bytes());
    fnv_update(hash, payload)
}

fn require_header(bytes: &[u8], expected_kind: u8) -> Result<(), ProtocolError> {
    if bytes[0] != PROTOCOL_VERSION {
        return Err(ProtocolError::UnsupportedVersion(bytes[0]));
    }
    if bytes[1] != expected_kind {
        return Err(ProtocolError::UnexpectedKind(bytes[1]));
    }
    Ok(())
}

/// Reads `N` bytes at `offset`; callers have already checked the frame length.
fn field<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N], ProtocolError> {
    bytes
        .get(offset..offset + N)
        .and_then(|field| field.try_into().ok())
        .ok_or(ProtocolError::IncorrectLength {
            expected: offset + N,
            actual: bytes.len(),
        })
}

fn require_length(bytes: &[u8], expected: usize) -> Result<(), ProtocolError> {
    if bytes.len() != expected {
        return Err(ProtocolError::IncorrectLength {
            expected,
            actual: bytes.len(),
        });
    }
    Ok(())
}

fn fnv_update(mut hash: u64, bytes: &[u8]) -> u64 {
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

impl fmt::Debug for CommandFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandFrame")
            .field("sequence", &self.sequence)
            .field("payload_bytes", &self.payload.len())
            .finish()
    }
}

impl fmt::Debug for CommandRejectionFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandRejectionFrame")
            .field("sequence", &self.sequence)
            .field("payload_bytes", &self.payload.len())
            .finish()
    }
}

impl fmt::Debug for SnapshotFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotFrame")
            .field("tick", &self.tick)
            .field("state_hash", &self.state_hash)
            .field("payload_bytes", &self.payload.len())
            .finish()
    }
}

impl fmt::Debug for Welcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Welcome")
            .field("player_id", &self.player_id)
            .field("tick_hz", &self.tick_hz)
            .field("max_players", &self.max_players)
            .field("current_tick", &self.current_tick)
            .field("connection_epoch", &self.connection_epoch)
            .field("reconnect_grace_ticks", &self.reconnect_grace_ticks)
            .field("reconnect_token", &"[redacted]")
            .finish()
    }
}

impl fmt::Debug for SnapshotFragment<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotFragment")
            .field("tick", &self.tick)
            .field("index", &self.index)
            .field("count", &self.count)
            .field("chunk_bytes", &self.chunk.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_round_trip_is_exact() {
        let encoded = encode_command(7, b"game command").unwrap();
        assert_eq!(
            decode_command(&encoded).unwrap(),
            CommandFrame {
                sequence: 7,
                payload: b"game command".to_vec()
            }
        );
    }

    #[test]
    fn malformed_command_is_rejected() {
        assert!(decode_command(&[PROTOCOL_VERSION, COMMAND_KIND]).is_err());
        assert!(encode_command(0, b"invalid").is_err());
    }

    #[test]
    fn snapshot_round_trip_verifies_hash() {
        let payload = b"opaque game state".to_vec();
        let snapshot = SnapshotFrame {
            tick: 9,
            state_hash: snapshot_hash(9, &payload),
            payload,
        };
        assert_eq!(
            decode_snapshot(&encode_snapshot(&snapshot).unwrap()).unwrap(),
            snapshot
        );
    }

    fn encoded_snapshot(tick: u64, payload_len: usize) -> Vec<u8> {
        let payload: Vec<u8> = (0..payload_len).map(|index| (index % 251) as u8).collect();
        encode_snapshot(&SnapshotFrame {
            tick,
            state_hash: snapshot_hash(tick, &payload),
            payload,
        })
        .unwrap()
    }

    fn raw_fragment(tick: u64, index: u8, count: u8, chunk: &[u8]) -> Vec<u8> {
        let mut bytes = vec![PROTOCOL_VERSION, SNAPSHOT_FRAGMENT_KIND];
        bytes.extend_from_slice(&tick.to_be_bytes());
        bytes.push(index);
        bytes.push(count);
        bytes.extend_from_slice(&u16::try_from(chunk.len()).unwrap().to_be_bytes());
        bytes.extend_from_slice(chunk);
        bytes
    }

    #[test]
    fn snapshot_fragment_wire_layout_is_exact() {
        let frame = encoded_snapshot(0x0102_0304_0506_0708, 4);
        let fragments =
            encode_snapshot_fragments(&frame, SNAPSHOT_FRAGMENT_HEADER_BYTES + 16).unwrap();

        assert_eq!(fragments.len(), 2);
        assert_eq!(
            fragments[0][..SNAPSHOT_FRAGMENT_HEADER_BYTES],
            [3, 4, 1, 2, 3, 4, 5, 6, 7, 8, 0, 2, 0, 16]
        );
        assert_eq!(fragments[0][SNAPSHOT_FRAGMENT_HEADER_BYTES..], frame[..16]);
        assert_eq!(
            fragments[1][..SNAPSHOT_FRAGMENT_HEADER_BYTES],
            [3, 4, 1, 2, 3, 4, 5, 6, 7, 8, 1, 2, 0, 8]
        );
        assert_eq!(fragments[1][SNAPSHOT_FRAGMENT_HEADER_BYTES..], frame[16..]);
    }

    #[test]
    fn snapshot_fragments_fit_the_budget_and_concatenate_to_the_frame() {
        let frame = encoded_snapshot(42, 5_000);
        let budget = 1_200;
        let fragments = encode_snapshot_fragments(&frame, budget).unwrap();

        assert_eq!(
            fragments.len(),
            frame
                .len()
                .div_ceil(budget - SNAPSHOT_FRAGMENT_HEADER_BYTES)
        );
        let mut reassembled = Vec::new();
        for (index, datagram) in fragments.iter().enumerate() {
            assert!(datagram.len() <= budget);
            let fragment = decode_snapshot_fragment(datagram).unwrap();
            assert_eq!(fragment.tick, 42);
            assert_eq!(usize::from(fragment.index), index);
            assert_eq!(usize::from(fragment.count), fragments.len());
            if index + 1 < fragments.len() {
                assert_eq!(
                    datagram.len(),
                    budget,
                    "only the last fragment may be short"
                );
            }
            reassembled.extend_from_slice(fragment.chunk);
        }
        assert_eq!(reassembled, frame);
        assert_eq!(
            decode_snapshot(&reassembled).unwrap(),
            decode_snapshot(&frame).unwrap()
        );
    }

    #[test]
    fn snapshot_fragment_count_follows_exact_chunk_boundaries() {
        let budget = 100;
        let capacity = budget - SNAPSHOT_FRAGMENT_HEADER_BYTES;
        for (frame_len, expected) in [
            (SNAPSHOT_HEADER_BYTES, 1),
            (capacity, 1),
            (capacity + 1, 2),
            (2 * capacity, 2),
            (2 * capacity + 1, 3),
            (MAX_SNAPSHOT_FRAGMENTS * capacity, MAX_SNAPSHOT_FRAGMENTS),
        ] {
            let frame = encoded_snapshot(1, frame_len - SNAPSHOT_HEADER_BYTES);
            let fragments = encode_snapshot_fragments(&frame, budget).unwrap();
            assert_eq!(fragments.len(), expected, "frame of {frame_len} bytes");
            assert_eq!(
                fragments.concat().len(),
                frame_len + expected * SNAPSHOT_FRAGMENT_HEADER_BYTES
            );
        }

        let frame = encoded_snapshot(
            1,
            MAX_SNAPSHOT_FRAGMENTS * capacity + 1 - SNAPSHOT_HEADER_BYTES,
        );
        assert_eq!(
            encode_snapshot_fragments(&frame, budget),
            Err(ProtocolError::TooManyFragments {
                maximum: MAX_SNAPSHOT_FRAGMENTS,
                required: MAX_SNAPSHOT_FRAGMENTS + 1,
            })
        );
    }

    #[test]
    fn minimum_fragmented_budget_carries_the_largest_snapshot() {
        let frame = encoded_snapshot(1, MAX_SNAPSHOT_PAYLOAD_BYTES);
        assert_eq!(frame.len(), MAX_SNAPSHOT_FRAME_BYTES);

        let fragments = encode_snapshot_fragments(&frame, MIN_FRAGMENTED_DATAGRAM_BYTES).unwrap();
        assert_eq!(fragments.len(), MAX_SNAPSHOT_FRAGMENTS);
        assert!(
            fragments
                .iter()
                .all(|fragment| fragment.len() <= MIN_FRAGMENTED_DATAGRAM_BYTES)
        );
        assert!(matches!(
            encode_snapshot_fragments(&frame, MIN_FRAGMENTED_DATAGRAM_BYTES - 1),
            Err(ProtocolError::TooManyFragments { .. })
        ));
    }

    #[test]
    fn fragmenting_rejects_unusable_budgets_and_non_snapshot_frames() {
        let frame = encoded_snapshot(1, 10);
        for budget in [0, SNAPSHOT_FRAGMENT_HEADER_BYTES] {
            assert_eq!(
                encode_snapshot_fragments(&frame, budget),
                Err(ProtocolError::DatagramBudgetTooSmall {
                    minimum: SNAPSHOT_FRAGMENT_HEADER_BYTES + 1,
                    actual: budget,
                })
            );
        }
        assert_eq!(
            encode_snapshot_fragments(&encode_command(1, b"not a snapshot").unwrap(), 100),
            Err(ProtocolError::UnexpectedKind(COMMAND_KIND))
        );
        assert!(matches!(
            encode_snapshot_fragments(&frame[..frame.len() - 1], 100),
            Err(ProtocolError::IncorrectLength { .. })
        ));
    }

    #[test]
    fn malformed_snapshot_fragments_are_rejected() {
        let valid = raw_fragment(9, 1, 2, b"chunk");
        assert_eq!(
            decode_snapshot_fragment(&valid).unwrap(),
            SnapshotFragment {
                tick: 9,
                index: 1,
                count: 2,
                chunk: b"chunk",
            }
        );

        let mut wrong_version = valid.clone();
        wrong_version[0] = PROTOCOL_VERSION + 1;
        let mut trailing = valid.clone();
        trailing.push(0);
        let cases = [
            (
                valid[..SNAPSHOT_FRAGMENT_HEADER_BYTES - 1].to_vec(),
                ProtocolError::IncorrectLength {
                    expected: SNAPSHOT_FRAGMENT_HEADER_BYTES,
                    actual: SNAPSHOT_FRAGMENT_HEADER_BYTES - 1,
                },
            ),
            (
                wrong_version,
                ProtocolError::UnsupportedVersion(PROTOCOL_VERSION + 1),
            ),
            (
                raw_fragment(9, 0, 0, b"chunk"),
                ProtocolError::InvalidFragmentCount(0),
            ),
            (
                raw_fragment(9, 0, 65, b"chunk"),
                ProtocolError::InvalidFragmentCount(65),
            ),
            (
                raw_fragment(9, 2, 2, b"chunk"),
                ProtocolError::InvalidFragmentIndex { index: 2, count: 2 },
            ),
            (raw_fragment(9, 0, 2, b""), ProtocolError::EmptyFragment),
            (
                valid[..valid.len() - 1].to_vec(),
                ProtocolError::IncorrectLength {
                    expected: valid.len(),
                    actual: valid.len() - 1,
                },
            ),
            (
                trailing,
                ProtocolError::IncorrectLength {
                    expected: valid.len(),
                    actual: valid.len() + 1,
                },
            ),
        ];
        for (bytes, expected) in cases {
            assert_eq!(decode_snapshot_fragment(&bytes), Err(expected.clone()));
            assert_eq!(decode_snapshot_datagram(&bytes), Err(expected));
        }
        assert_eq!(
            decode_snapshot_fragment(&encoded_snapshot(1, 4)),
            Err(ProtocolError::UnexpectedKind(SNAPSHOT_KIND))
        );
    }

    #[test]
    fn snapshot_datagrams_are_classified_as_whole_or_fragment() {
        let frame = encoded_snapshot(3, 8);
        assert_eq!(
            decode_snapshot_datagram(&frame).unwrap(),
            SnapshotDatagram::Snapshot(decode_snapshot(&frame).unwrap())
        );
        let fragment = raw_fragment(3, 0, 2, &frame[..10]);
        assert_eq!(
            decode_snapshot_datagram(&fragment).unwrap(),
            SnapshotDatagram::Fragment(SnapshotFragment {
                tick: 3,
                index: 0,
                count: 2,
                chunk: &frame[..10],
            })
        );
        for invalid in [
            Vec::new(),
            vec![PROTOCOL_VERSION],
            encode_command(1, b"command").unwrap(),
            encode_welcome(Welcome {
                player_id: 1,
                tick_hz: 20,
                max_players: 2,
                current_tick: 0,
                connection_epoch: 1,
                reconnect_token: [0; RECONNECT_TOKEN_BYTES],
                reconnect_grace_ticks: 1,
            })
            .to_vec(),
        ] {
            assert!(decode_snapshot_datagram(&invalid).is_err());
        }
    }

    #[test]
    fn owned_snapshot_decode_matches_borrowed_decode() {
        let frame = encoded_snapshot(11, 300);
        assert_eq!(
            decode_snapshot_owned(frame.clone()).unwrap(),
            decode_snapshot(&frame).unwrap()
        );
        let mut corrupted = frame;
        let last = corrupted.len() - 1;
        corrupted[last] ^= 0xff;
        assert!(matches!(
            decode_snapshot_owned(corrupted),
            Err(ProtocolError::InvalidStateHash { .. })
        ));
    }

    #[test]
    fn command_rejections_are_bounded_distinct_and_sequence_correlated() {
        let bytes = encode_command_rejection(17, b"private feedback").unwrap();
        assert_eq!(bytes[..8], [3, 5, 0, 0, 0, 17, 0, 16]);
        assert_eq!(
            decode_command_rejection(&bytes).unwrap(),
            CommandRejectionFrame {
                sequence: 17,
                payload: b"private feedback".to_vec()
            }
        );
        assert!(decode_command(&bytes).is_err());
        assert!(decode_command_rejection(&encode_command(17, b"feedback").unwrap()).is_err());
        assert!(encode_command_rejection(0, b"").is_err());
        assert!(
            encode_command_rejection(1, &vec![0; MAX_COMMAND_REJECTION_PAYLOAD_BYTES + 1]).is_err()
        );
        for length in 0..bytes.len() {
            assert!(decode_command_rejection(&bytes[..length]).is_err());
        }
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(decode_command_rejection(&trailing).is_err());
        let mut invalid = bytes;
        invalid[0] = 99;
        assert!(decode_command_rejection(&invalid).is_err());
    }

    #[test]
    fn welcome_carries_reconnect_identity() {
        let welcome = Welcome {
            player_id: 7,
            tick_hz: 20,
            max_players: 16,
            current_tick: 99,
            connection_epoch: 3,
            reconnect_token: [0xab; RECONNECT_TOKEN_BYTES],
            reconnect_grace_ticks: 600,
        };
        assert_eq!(decode_welcome(&encode_welcome(welcome)).unwrap(), welcome);
    }
}
