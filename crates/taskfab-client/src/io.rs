//! The byte stream of a connection, whatever its transport, and the connector that hands one
//! stream to one `tonic` channel.

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio::net::TcpStream;

/// The TLS error a connection's stream met, kept for the connection attempt: a server that
/// refuses the client certificate tells it after the handshake, and the HTTP/2 layer drops
/// that error when the connection fails under a call.
#[derive(Clone, Default)]
pub(crate) struct Fault(Arc<Mutex<Option<rustls::Error>>>);

impl Fault {
    /// The TLS error met so far, if any.
    pub(crate) fn take(&self) -> Option<rustls::Error> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).take()
    }

    fn record<T>(&self, poll: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if let Poll::Ready(Err(error)) = &poll
            && let Some(tls) = error
                .get_ref()
                .and_then(|inner| inner.downcast_ref::<rustls::Error>())
        {
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(tls.clone());
        }
        poll
    }
}

/// A connection's byte stream, with the TLS error it met.
pub(crate) struct ClientIo {
    stream: Stream,
    fault: Fault,
}

impl ClientIo {
    pub(crate) fn new(stream: Stream, fault: Fault) -> Self {
        Self { stream, fault }
    }
}

/// The byte stream of one transport.
pub(crate) enum Stream {
    Tcp(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
    Duplex(DuplexStream),
}

macro_rules! delegate {
    ($self:ident, $s:ident => $call:expr) => {{
        let this = $self.get_mut();
        let poll = match &mut this.stream {
            Stream::Tcp($s) => $call,
            Stream::Tls($s) => $call,
            #[cfg(unix)]
            Stream::Unix($s) => $call,
            Stream::Duplex($s) => $call,
        };
        this.fault.record(poll)
    }};
}

impl AsyncRead for ClientIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        delegate!(self, s => Pin::new(s).poll_read(cx, buf))
    }
}

impl AsyncWrite for ClientIo {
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
        match &self.stream {
            Stream::Tcp(s) => s.is_write_vectored(),
            Stream::Tls(s) => s.is_write_vectored(),
            #[cfg(unix)]
            Stream::Unix(s) => s.is_write_vectored(),
            Stream::Duplex(s) => s.is_write_vectored(),
        }
    }
}

/// The error of a channel whose connection is gone: the request was never sent, so that
/// any call may be sent again once the client has reconnected.
#[derive(Debug, thiserror::Error)]
#[error("the connection to the server was closed; the request was not sent")]
pub(crate) struct NotSent;

/// Hands `io` to the first connection of a channel, and refuses the next ones: the client
/// reconnects itself, checking the server's version, instead of letting `tonic` do it.
/// `closed` is called when the channel asks for another connection.
pub(crate) fn once(
    io: ClientIo,
    closed: impl Fn() + Send + Sync + 'static,
) -> impl tower::Service<
    tonic::transport::Uri,
    Response = TokioIo<ClientIo>,
    Error = io::Error,
    Future = std::future::Ready<io::Result<TokioIo<ClientIo>>>,
> + Send
+ Clone
+ 'static {
    let slot = Arc::new(Mutex::new(Some(io)));
    let closed = Arc::new(closed);
    tower::service_fn(move |_| {
        let io = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
        std::future::ready(match io {
            Some(io) => Ok(TokioIo::new(io)),
            None => {
                closed();
                Err(io::Error::other(NotSent))
            }
        })
    })
}
