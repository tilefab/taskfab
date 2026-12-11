//! The gRPC protocol of taskfab: the `.proto` files, the code generated from them, and
//! the conversions to and from the types of `taskfab-api`.
//!
//! - [`pb`]: the messages and the `Engine` service of `taskfab.v1`, generated from
//!   `proto/taskfab/v1/engine.proto` (the contract for clients in other languages).
//! - [`convert`]: [`ToProto`] and [`FromProto`] between the API types and the messages.
//! - [`request`]: the arguments of each RPC, read from its request message.
//! - [`status`]: the engine errors as gRPC statuses, and back.
//! - [`snapshot`]: a snapshot cut into chunks, and put back together.

#![forbid(unsafe_code)]

pub mod convert;
#[doc(hidden)]
pub mod fuzzing;
pub mod request;
pub mod snapshot;
pub mod status;

pub use convert::{ConvertError, ConvertResult, FromProto, ToProto};

/// The messages and the service of the package `taskfab.v1`, generated from its `.proto`
/// file (the test `generated` checks that they match).
#[allow(
    missing_docs,
    unreachable_pub,
    clippy::all,
    clippy::pedantic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "generated code"
)]
pub mod pb {
    include!("generated/taskfab.v1.rs");
}

/// The version of the protocol this crate implements, `1.<minor>`: the minor version grows
/// with each additive change of `taskfab.v1`.
pub const PROTOCOL_VERSION: &str = "1.0";

/// The major version of the protocol: a client refuses a server of another one.
pub const PROTOCOL_MAJOR: u32 = 1;

/// The policy of post-quantum key exchange in TLS (TRANSPORT §5).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PqPolicy {
    /// The hybrid group X25519MLKEM768 first, then X25519.
    #[default]
    Prefer,
    /// The hybrid group only: a peer without it is refused at the handshake.
    Require,
}

/// The major version of a protocol version `<major>.<minor>`, if it is one.
pub fn protocol_major(version: &str) -> Option<u32> {
    let (major, minor) = version.split_once('.')?;
    minor.parse::<u32>().ok()?;
    major.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_versions_are_read() {
        assert_eq!(protocol_major(PROTOCOL_VERSION), Some(PROTOCOL_MAJOR));
        assert_eq!(protocol_major("2.13"), Some(2));
        assert_eq!(protocol_major("1"), None);
        assert_eq!(protocol_major("1.x"), None);
    }
}
