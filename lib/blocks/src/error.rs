//! Error types for block parsing.

/// Error type for block/transaction parsing.
#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    #[error("invalid instruction data")]
    InvalidData,

    #[error("invalid public key")]
    InvalidPubkey,

    #[error("invalid transaction id")]
    InvalidTxId,

    #[error("missing account: {0}")]
    MissingAccount(&'static str),

    #[error("deserialization failed: {0}")]
    Deserialization(String),

    #[error("event/instruction mismatch: {0}")]
    EventMismatch(&'static str),

    #[error("instruction emitted no {0} event")]
    MissingEvent(&'static str),

    #[error("event instruction has no tapedrive instruction as its caller")]
    OrphanEvent,

    #[error("invalid event data")]
    InvalidEvent,

    #[error("inner instruction has no stack height")]
    MissingStackHeight,

    #[error("inner instructions are out of place: {0}")]
    InnerStructure(&'static str),
}
