//! Ordered channel frames carried by the wire protocol.

/// Stable scheduling class. Its value is explicitly encoded as one byte.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[repr(u8)]
pub enum ChannelClass {
    /// Catalogue, session state and connection lifecycle.
    Control = 0,
    /// Shape registration followed by subscription requests.
    Requests = 1,
    /// One independent query/subscription or authorization-intent delivery.
    Delivery = 2,
    /// The initial single authored-write FIFO.
    Writes = 3,
    /// One independent immutable large-value transfer.
    LargeValue = 4,
    /// Immutable chunk lookup/response traffic without semantic authority.
    Auxiliary = 5,
    /// Replies needed to release buffers retained by ordinary traffic.
    Progress = 6,
}

/// Physical channel extent. `sequence` is contiguous within one generation;
/// receivers must never skip bytes in a stateful compressed stream.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChannelFrame {
    /// Connection-direction slot.
    pub(crate) channel: u16,
    /// Fresh generation when a slot is reset.
    pub(crate) generation: u64,
    /// Contiguous frame ordinal within this generation.
    pub(crate) sequence: u64,
    /// Scheduling class fixed for the generation.
    pub(crate) class: ChannelClass,
    /// Whether this starts a logical message.
    pub(crate) first: bool,
    /// Whether this completes a logical message.
    pub(crate) last: bool,
    /// Exact decoded semantic size; nonzero only on the first extent.
    /// Total semantic bytes, or zero on continuation extents.
    pub(crate) message_len: u32,
    /// Exact decoded size produced by this codec flush, checked before decode.
    pub(crate) decoded_len: u32,
    /// The bounded flushed compressed bytes.
    #[serde(with = "serde_bytes")]
    pub(crate) payload: Vec<u8>,
}
