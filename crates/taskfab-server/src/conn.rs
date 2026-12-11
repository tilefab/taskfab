//! The connections the server accepts, and what it knows of their peer.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio::net::TcpStream;
use tonic::transport::server::Connected;

use crate::auth::identity::{CertIdentityError, Identity};
use crate::limits::ConnectionSlot;

/// How a connection reached the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Transport {
    /// TCP with TLS.
    Tls,
    /// Plaintext TCP on a loopback address (`allow_insecure_loopback`).
    Loopback,
    /// The Unix socket: the peer's user id from the kernel.
    #[cfg_attr(
        not(unix),
        allow(dead_code, reason = "Unix sockets are accepted on Unix only")
    )]
    Unix(u32),
    /// An in-process connection (`ServerHandle::connect_in_memory`), treated as loopback.
    Memory,
}

/// What the server knows of a connection's peer: inserted in every request.
#[derive(Debug, Clone)]
pub(crate) struct PeerInfo {
    /// The peer's address for the audit, or `local`.
    pub(crate) peer: String,
    pub(crate) transport: Transport,
    /// The identity of the client certificate verified during the handshake, if one was
    /// presented, or why it gives none.
    pub(crate) cert: Option<Result<Identity, CertIdentityError>>,
    /// The connection's place in its pool and its binding to an identity.
    pub(crate) slot: Arc<ConnectionSlot>,
}

enum Io {
    Tcp(TcpStream),
    Tls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
    Memory(DuplexStream),
}

/// An accepted connection.
pub(crate) struct Conn {
    io: Io,
    info: PeerInfo,
}

impl std::fmt::Debug for Conn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

impl Conn {
    pub(crate) fn tcp(stream: TcpStream, info: PeerInfo) -> Self {
        Self {
            io: Io::Tcp(stream),
            info,
        }
    }

    pub(crate) fn tls(stream: tokio_rustls::server::TlsStream<TcpStream>, info: PeerInfo) -> Self {
        Self {
            io: Io::Tls(Box::new(stream)),
            info,
        }
    }

    #[cfg(unix)]
    pub(crate) fn unix(stream: tokio::net::UnixStream, info: PeerInfo) -> Self {
        Self {
            io: Io::Unix(stream),
            info,
        }
    }

    pub(crate) fn memory(stream: DuplexStream, info: PeerInfo) -> Self {
        Self {
            io: Io::Memory(stream),
            info,
        }
    }
}

impl Connected for Conn {
    type ConnectInfo = PeerInfo;

    fn connect_info(&self) -> PeerInfo {
        self.info.clone()
    }
}

macro_rules! delegate {
    ($self:ident, $s:ident => $call:expr) => {
        match &mut $self.get_mut().io {
            Io::Tcp($s) => $call,
            Io::Tls($s) => $call,
            #[cfg(unix)]
            Io::Unix($s) => $call,
            Io::Memory($s) => $call,
        }
    };
}

impl AsyncRead for Conn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        delegate!(self, s => Pin::new(s).poll_read(cx, buf))
    }
}

impl AsyncWrite for Conn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        delegate!(self, s => Pin::new(s).poll_write(cx, buf))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        delegate!(self, s => Pin::new(s).poll_flush(cx))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        delegate!(self, s => Pin::new(s).poll_shutdown(cx))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        delegate!(self, s => Pin::new(s).poll_write_vectored(cx, bufs))
    }

    fn is_write_vectored(&self) -> bool {
        match &self.io {
            Io::Tcp(s) => s.is_write_vectored(),
            Io::Tls(s) => s.is_write_vectored(),
            #[cfg(unix)]
            Io::Unix(s) => s.is_write_vectored(),
            Io::Memory(s) => s.is_write_vectored(),
        }
    }
}
