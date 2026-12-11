//! The errors of building a client and of connecting it.

use std::path::PathBuf;

use taskfab_mirror::ConnectionError;

/// Why a client could not be built, or could not connect (API §11.4).
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError {
    /// The endpoint cannot be used.
    #[error("invalid endpoint {endpoint:?}: {reason}")]
    InvalidEndpoint {
        /// The endpoint as given.
        endpoint: String,
        /// Why.
        reason: String,
    },
    /// `http://` towards an address that is not loopback.
    #[error(
        "refused endpoint {endpoint:?}: plaintext `http://` is allowed towards a loopback address only, so that a token never crosses a network in clear; use `https://`"
    )]
    InsecureEndpoint {
        /// The endpoint as given.
        endpoint: String,
    },
    /// The token file is unreadable, empty, or readable by group or others (Unix).
    #[error("token file {}: {reason}", path.display())]
    TokenFile {
        /// The file.
        path: PathBuf,
        /// Why.
        reason: String,
    },
    /// The token variable is unset, empty or not text (OVERVIEW D111).
    #[error("token variable {name}: {reason}")]
    TokenEnv {
        /// The variable.
        name: String,
        /// Why.
        reason: String,
    },
    /// A certificate or key file cannot be used.
    #[error("certificate {}: {reason}", path.display())]
    Certificate {
        /// The file, or `<pem>` for PEM text given in code.
        path: PathBuf,
        /// Why.
        reason: String,
    },
    /// The connection failed (`connect` and `reconnect` only).
    #[error("connection failed: {0}")]
    Connection(ConnectionError),
}
