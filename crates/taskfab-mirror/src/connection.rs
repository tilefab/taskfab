//! The connection state of a remote `EngineApi`, defined here so that the mirror and the
//! console library can use it without depending on the network client.

use std::fmt;
use std::time::Duration;

use taskfab_api::Info;

/// Why a connection failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConnectionErrorKind {
    /// The server refused the token or the client certificate.
    Unauthenticated,
    /// The server's certificate could not be verified.
    ServerCertificate,
    /// The server speaks another major version of the protocol.
    Incompatible {
        /// The server's protocol version.
        server: String,
        /// The client's protocol version.
        client: String,
    },
    /// A token or certificate file that cannot be used.
    Configuration,
    /// Any other failure.
    Other,
}

impl fmt::Display for ConnectionErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unauthenticated => f.write_str("authentication refused"),
            Self::ServerCertificate => f.write_str("server certificate not trusted"),
            Self::Incompatible { server, client } => write!(
                f,
                "incompatible protocol (server {server}, client {client})"
            ),
            Self::Configuration => f.write_str("configuration"),
            Self::Other => f.write_str("connection error"),
        }
    }
}

/// A connection failure: a kind and a message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{kind}: {message}")]
#[non_exhaustive]
pub struct ConnectionError {
    /// What failed.
    pub kind: ConnectionErrorKind,
    /// The details.
    pub message: String,
}

impl ConnectionError {
    /// A connection error.
    pub fn new(kind: ConnectionErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

/// The state of the connection to a remote engine.
#[derive(Debug, Clone, PartialEq)]
#[allow(
    clippy::large_enum_variant,
    reason = "a connection state changes a few times a minute at most"
)]
#[non_exhaustive]
pub enum ConnectionState {
    /// The first connection is being made.
    Connecting,
    /// Connected, to the engine `info` describes.
    Connected {
        /// The engine's info, read at the connection.
        info: Info,
    },
    /// The connection was lost, and is being made again.
    Reconnecting {
        /// The number of the next attempt, from 1.
        attempt: u32,
        /// The time before the next attempt.
        next_in: Duration,
        /// Why the last attempt failed.
        last_error: ConnectionError,
    },
    /// A fatal failure: no automatic retry.
    Failed {
        /// Why.
        error: ConnectionError,
    },
}

impl ConnectionState {
    /// Whether the connection is up.
    pub fn is_connected(&self) -> bool {
        matches!(self, Self::Connected { .. })
    }
}
