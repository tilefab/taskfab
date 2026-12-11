//! The endpoint of a client: `https://host:port`, `http://` towards loopback, `unix:///path`,
//! or an in-process connection (CLIENT §2.1).

use std::fmt;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use tokio::io::DuplexStream;

use crate::error::ClientError;

/// Makes a new in-process connection.
pub(crate) type InProcess =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = io::Result<DuplexStream>> + Send>> + Send + Sync>;

/// Where the client connects.
#[derive(Clone)]
pub(crate) enum Endpoint {
    /// TLS over TCP.
    Tls {
        /// The host name or address, also the name the server's certificate must hold.
        host: String,
        port: u16,
    },
    /// Plaintext TCP towards a loopback address.
    Plain(SocketAddr),
    /// A Unix domain socket.
    Unix(PathBuf),
    /// A connection in the same process.
    InProcess(InProcess),
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tls { host, port } => write!(f, "https://{host}:{port}"),
            Self::Plain(addr) => write!(f, "http://{addr}"),
            Self::Unix(path) => write!(f, "unix://{}", path.display()),
            Self::InProcess(_) => f.write_str("in-process"),
        }
    }
}

impl Endpoint {
    /// Reads an endpoint.
    pub(crate) fn parse(text: &str) -> Result<Self, ClientError> {
        let invalid = |reason: &str| ClientError::InvalidEndpoint {
            endpoint: text.to_owned(),
            reason: reason.to_owned(),
        };
        if let Some(path) = text.strip_prefix("unix://") {
            if cfg!(not(unix)) {
                return Err(invalid(
                    "Unix domain sockets are not supported on this platform",
                ));
            }
            if !path.starts_with('/') {
                return Err(invalid("a Unix socket path is absolute: `unix:///path`"));
            }
            return Ok(Self::Unix(PathBuf::from(path)));
        }
        let (tls, rest) = if let Some(rest) = text.strip_prefix("https://") {
            (true, rest)
        } else if let Some(rest) = text.strip_prefix("http://") {
            (false, rest)
        } else {
            return Err(invalid("the scheme is `https://`, `http://` or `unix://`"));
        };
        let rest = rest.strip_suffix('/').unwrap_or(rest);
        if rest.contains(['/', '?', '#', '@']) {
            return Err(invalid("an endpoint has no path, query or user"));
        }
        let default_port = if tls { 443 } else { 80 };
        let (host, port) = if let Some(bracketed) = rest.strip_prefix('[') {
            let (host, after) = bracketed
                .split_once(']')
                .ok_or_else(|| invalid("an IPv6 address is closed by `]`"))?;
            let port = match after {
                "" => None,
                p => Some(
                    p.strip_prefix(':')
                        .ok_or_else(|| invalid("a port follows `:`"))?,
                ),
            };
            (host, port)
        } else {
            match rest.rsplit_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (rest, None),
            }
        };
        if host.is_empty() {
            return Err(invalid("the host is missing"));
        }
        let port = match port {
            Some(p) => p
                .parse::<u16>()
                .map_err(|_| invalid("the port is not a number"))?,
            None => default_port,
        };
        if tls {
            return Ok(Self::Tls {
                host: host.to_owned(),
                port,
            });
        }
        let ip = if host.eq_ignore_ascii_case("localhost") {
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        } else {
            match host.parse::<IpAddr>() {
                Ok(ip) if ip.is_loopback() => ip,
                _ => {
                    return Err(ClientError::InsecureEndpoint {
                        endpoint: text.to_owned(),
                    });
                }
            }
        };
        Ok(Self::Plain(SocketAddr::new(ip, port)))
    }

    /// The authority of the HTTP/2 requests.
    pub(crate) fn authority(&self) -> String {
        match self {
            Self::Tls { host, port } if host.contains(':') => format!("[{host}]:{port}"),
            Self::Tls { host, port } => format!("{host}:{port}"),
            Self::Plain(addr) => addr.to_string(),
            Self::Unix(_) | Self::InProcess(_) => "localhost".to_owned(),
        }
    }

    pub(crate) fn is_tls(&self) -> bool {
        matches!(self, Self::Tls { .. })
    }

    pub(crate) fn is_unix(&self) -> bool {
        matches!(self, Self::Unix(_))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic, reason = "tests")]

    use super::*;

    fn parse(text: &str) -> String {
        format!("{:?}", Endpoint::parse(text).unwrap())
    }

    #[test]
    fn endpoints_are_read() {
        assert_eq!(
            parse("https://engine.example:7443"),
            "https://engine.example:7443"
        );
        assert_eq!(
            parse("https://engine.example/"),
            "https://engine.example:443"
        );
        assert_eq!(parse("https://[::1]:7443"), "https://::1:7443");
        assert_eq!(parse("http://127.0.0.1:7443"), "http://127.0.0.1:7443");
        assert_eq!(parse("http://localhost:7443"), "http://127.0.0.1:7443");
        assert_eq!(parse("http://[::1]:7443"), "http://[::1]:7443");
        if cfg!(unix) {
            assert_eq!(
                parse("unix:///run/app/engine.sock"),
                "unix:///run/app/engine.sock"
            );
        }
    }

    #[test]
    fn plaintext_is_refused_outside_loopback() {
        for text in [
            "http://10.0.0.1:7443",
            "http://engine.example:7443",
            "http://0.0.0.0:1",
        ] {
            assert!(
                matches!(
                    Endpoint::parse(text),
                    Err(ClientError::InsecureEndpoint { .. })
                ),
                "{text}"
            );
        }
    }

    #[test]
    fn malformed_endpoints_are_refused() {
        for text in [
            "engine.example:7443",
            "ftp://engine.example",
            "https://",
            "https://engine.example:port",
            "https://engine.example/path",
            "https://user@engine.example",
            "https://[::1",
            "unix://relative.sock",
        ] {
            assert!(
                matches!(
                    Endpoint::parse(text),
                    Err(ClientError::InvalidEndpoint { .. })
                ),
                "{text}"
            );
        }
    }
}
