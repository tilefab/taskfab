//! The configuration errors of the server, reported by `build()` and `start()`.

/// Why the server cannot be built or started. The errors of the calls themselves are
/// those of `taskfab-api`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ServerError {
    /// A configuration item is invalid: a token or role file, a certificate, a setting.
    #[error("{item}: {reason}")]
    Config {
        /// The item at fault: a file, a setting.
        item: String,
        /// What is wrong.
        reason: String,
    },
    /// A file or a socket could not be used.
    #[error("{item}: {reason}")]
    Io {
        /// The file, the address or the socket.
        item: String,
        /// The system's error.
        reason: String,
    },
    /// A listener lacks the authentication it needs (TRANSPORT §6.1).
    #[error("listener {listener}: {reason}")]
    Listener {
        /// The listener: its address or path.
        listener: String,
        /// What it lacks.
        reason: String,
    },
    /// The server has no listener.
    #[error("the server has no listener")]
    NoListener,
}

impl ServerError {
    pub(crate) fn config(item: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::Config {
            item: item.into(),
            reason: reason.into(),
        }
    }

    pub(crate) fn io(item: impl Into<String>, error: &std::io::Error) -> Self {
        Self::Io {
            item: item.into(),
            reason: error.to_string(),
        }
    }
}
