use bitcoin::consensus;

/// Errors that can occur when communicating with Bitcoin Core via IPC.
#[derive(Debug, thiserror::Error)]
pub enum BitcoinCapnpError {
    /// A Cap'n Proto serialization or RPC error.
    #[error("Cap'n Proto error: {0}")]
    CapnpError(#[from] capnp::Error),
    /// An I/O error on the UNIX socket connection.
    #[error("I/O error: {0}")]
    IoError(#[from] std::io::Error),
    /// The block header returned by Bitcoin Core failed to deserialize.
    #[error("Invalid block header: {0}")]
    InvalidHeader(#[from] consensus::encode::Error),
    /// The block header had an unexpected length.
    #[error("Invalid block header length")]
    InvalidHeaderLength,
    /// The block template returned by Bitcoin Core had an invalid structure.
    #[error("Invalid block structure")]
    InvalidBlockStructure,
    /// The operation was cancelled by the caller.
    #[error("Operation cancelled")]
    Cancelled,
    /// The internal actor thread has disconnected.
    #[error("Actor thread disconnected")]
    ActorDisconnected,
    /// The requested monitor ID does not exist in the actor.
    #[error("Monitor not found: {0}")]
    MonitorNotFound(u64),
    /// The structured coinbase data returned by the node failed validation
    /// (malformed required outputs, invalid witness, invalid reward amount,
    /// or an out-of-range final scriptSig produced by assembly).
    #[error("Invalid structured coinbase data: {0}")]
    InvalidCoinbaseData(String),
}
