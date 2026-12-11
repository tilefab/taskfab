//! The connections the server accepts, and what it knows of their peer.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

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
    /// Its calls in progress, for the idle timeout.
    pub(crate) activity: Arc<Activity>,
}

/// The calls in progress on a connection: one without any for the idle timeout is closed
/// (API §9.4).
#[derive(Debug)]
pub(crate) struct Activity {
    active: AtomicUsize,
    last: Mutex<Instant>,
    closed: AtomicBool,
    reader: Mutex<Option<Waker>>,
}

impl Activity {
    /// The activity of a new connection, watched by a task that closes it once it has been
    /// idle for `timeout`. The task ends with the connection.
    pub(crate) fn watch(timeout: Duration) -> Arc<Self> {
        let activity = Arc::new(Self {
            active: AtomicUsize::new(0),
            last: Mutex::new(Instant::now()),
            closed: AtomicBool::new(false),
            reader: Mutex::new(None),
        });
        let weak = Arc::downgrade(&activity);
        tokio::spawn(async move {
            let mut wait = timeout;
            loop {
                tokio::time::sleep(wait).await;
                let Some(activity) = weak.upgrade() else {
                    break;
                };
                match activity.idle_for() {
                    Some(idle) if idle >= timeout => {
                        tracing::debug!(target: "taskfab_server", "closing an idle connection");
                        activity.close();
                        break;
                    }
                    Some(idle) => wait = timeout - idle,
                    None => wait = timeout,
                }
            }
        });
        activity
    }

    /// Marks a call in progress until the returned value is dropped.
    pub(crate) fn begin(self: &Arc<Self>) -> Busy {
        self.active.fetch_add(1, Ordering::SeqCst);
        self.touch();
        Busy(Arc::clone(self))
    }

    fn touch(&self) {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Instant::now();
    }

    /// How long the connection has been without a call; `None` while one is in progress.
    fn idle_for(&self) -> Option<Duration> {
        if self.active.load(Ordering::SeqCst) > 0 {
            return None;
        }
        Some(
            self.last
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .elapsed(),
        )
    }

    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        if let Some(waker) = self
            .reader
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            waker.wake();
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn register(&self, waker: &Waker) {
        let mut reader = self.reader.lock().unwrap_or_else(PoisonError::into_inner);
        if !reader.as_ref().is_some_and(|w| w.will_wake(waker)) {
            *reader = Some(waker.clone());
        }
    }
}

/// A call in progress on a connection.
#[derive(Debug)]
pub(crate) struct Busy(Arc<Activity>);

impl Drop for Busy {
    fn drop(&mut self) {
        self.0.touch();
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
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
        delegate!(@io $self.get_mut().io, $s => $call)
    };
    (@io $io:expr, $s:ident => $call:expr) => {
        match &mut $io {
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
        let this = self.get_mut();
        // An idle connection reads as closed: the HTTP/2 server ends it.
        if this.info.activity.is_closed() {
            return Poll::Ready(Ok(()));
        }
        this.info.activity.register(cx.waker());
        delegate!(@io this.io, s => Pin::new(s).poll_read(cx, buf))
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
