//! The connection of a client: made at the first call and checked with `GetInfo`, made again
//! with a backoff after a loss, `Failed` after a fatal error (CLIENT §2.1, §2.2).

use std::error::Error as StdError;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use rustls::ClientConfig;
use rustls::pki_types::ServerName;
use taskfab_api::{ApiError, Info};
use taskfab_mirror::{ConnectionError, ConnectionErrorKind, ConnectionState};
use taskfab_protocol::convert::FromProto;
use taskfab_protocol::pb;
use taskfab_protocol::pb::engine_client::EngineClient;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::Instant;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

use crate::credentials::{TlsSettings, TokenSource};
use crate::endpoint::Endpoint;
use crate::error::ClientError;
use crate::io::{self, ClientIo, Fault, NotSent, Stream};

/// The largest response the client takes.
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
/// The largest request it sends: the server's limit.
const MAX_REQUEST_BYTES: usize = 1024 * 1024;

/// What a client is built from.
#[derive(Debug)]
pub(crate) struct Settings {
    pub(crate) endpoint: Endpoint,
    pub(crate) token: TokenSource,
    pub(crate) tls: TlsSettings,
    pub(crate) connect_timeout: Duration,
}

impl Settings {
    /// Reads the token and the certificate files.
    fn credentials(&self) -> Result<Credentials, ClientError> {
        let tls = if self.endpoint.is_tls() {
            Some(self.tls.config()?)
        } else {
            None
        };
        Ok(Credentials {
            tls,
            token: self.token.read()?,
        })
    }
}

#[derive(Debug, Clone)]
struct Credentials {
    tls: Option<Arc<ClientConfig>>,
    token: Option<String>,
}

/// The current channel, and the number of the connection it runs on.
#[derive(Debug, Default)]
struct Slot {
    channel: Option<Channel>,
    generation: u64,
}

/// Why a connection attempt failed.
#[derive(Debug)]
enum Failure {
    /// No automatic retry: `Failed`.
    Fatal(ConnectionError),
    /// Retried with the backoff: `Reconnecting`.
    Transient(ConnectionError),
}

/// Why there is no channel to call on.
#[derive(Debug, Clone)]
pub(crate) struct Unready {
    pub(crate) error: ConnectionError,
    pub(crate) fatal: bool,
}

impl Unready {
    /// The error a call returns: `Unauthenticated` for a refused identity, `Unavailable`
    /// otherwise (CLIENT §2.2).
    pub(crate) fn api_error(&self) -> ApiError {
        failure_error(&self.error, self.fatal)
    }
}

fn failure_error(error: &ConnectionError, fatal: bool) -> ApiError {
    let message = if fatal {
        format!("the client has failed: {error}")
    } else {
        format!("the server is not reachable: {error}")
    };
    match error.kind {
        ConnectionErrorKind::Unauthenticated => ApiError::Unauthenticated { message },
        _ => ApiError::Unavailable { message },
    }
}

/// The state shared by a client and its `EngineApi`.
pub(crate) struct Inner {
    settings: Settings,
    credentials: Mutex<Credentials>,
    slot: tokio::sync::Mutex<Slot>,
    state: watch::Sender<ConnectionState>,
    reconnecting: AtomicBool,
    info: Mutex<Option<Info>>,
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inner")
            .field("endpoint", &self.settings.endpoint)
            .field("state", &*self.state.borrow())
            .finish_non_exhaustive()
    }
}

/// The delay before reconnection attempt `attempt` (from 1): 0.5 s doubled up to 30 s,
/// ±20 % (CLIENT §2.2).
pub(crate) fn backoff(attempt: u32) -> Duration {
    let base = 0.5 * 2f64.powi(attempt.saturating_sub(1).min(16) as i32);
    let jitter = 0.8 + fastrand::f64() * 0.4;
    Duration::from_secs_f64(base.min(30.0) * jitter)
}

/// `request` with its deadline and, if any, the bearer token.
pub(crate) fn request<T>(message: T, token: Option<&str>, timeout: Duration) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(timeout);
    if let Some(token) = token
        && let Ok(value) = format!("Bearer {token}").parse()
    {
        request.metadata_mut().insert("authorization", value);
    }
    request
}

/// The text of an error and its sources.
fn chain(error: &(dyn StdError + 'static)) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(e) = source {
        let next = e.to_string();
        if !text.contains(&next) {
            text.push_str(": ");
            text.push_str(&next);
        }
        source = e.source();
    }
    text
}

/// The first error of type `E` in the sources of `error`, looking inside `io::Error`s.
fn find<'a, E: StdError + 'static>(error: &'a (dyn StdError + 'static)) -> Option<&'a E> {
    let mut current = Some(error);
    while let Some(e) = current {
        if let Some(found) = e.downcast_ref::<E>() {
            return Some(found);
        }
        if let Some(found) = e
            .downcast_ref::<std::io::Error>()
            .and_then(|io| io.get_ref())
            .and_then(|inner| inner.downcast_ref::<E>())
        {
            return Some(found);
        }
        current = e.source();
    }
    None
}

/// Whether a call failed because its connection was gone before it was sent.
pub(crate) fn not_sent(status: &Status) -> bool {
    status
        .source()
        .is_some_and(|source| find::<NotSent>(source).is_some())
}

/// Whether a call failed on its connection rather than in the server: a lost connection,
/// or the end of the server.
pub(crate) fn is_transport(status: &Status) -> bool {
    status.source().is_some() || (status.code() == Code::Unavailable && status.details().is_empty())
}

/// The failure of a connection attempt that ended with `error`.
fn classify(error: &(dyn StdError + 'static)) -> Failure {
    use rustls::AlertDescription as A;
    let message = chain(error);
    match find::<rustls::Error>(error) {
        Some(rustls::Error::InvalidCertificate(_) | rustls::Error::NoCertificatesPresented) => {
            Failure::Fatal(ConnectionError::new(
                ConnectionErrorKind::ServerCertificate,
                message,
            ))
        }
        Some(rustls::Error::AlertReceived(
            A::CertificateRequired
            | A::BadCertificate
            | A::UnknownCA
            | A::CertificateRevoked
            | A::CertificateExpired
            | A::CertificateUnknown
            | A::UnsupportedCertificate
            | A::AccessDenied,
        )) => Failure::Fatal(ConnectionError::new(
            ConnectionErrorKind::Unauthenticated,
            format!("the server refused the client certificate: {message}"),
        )),
        _ => Failure::Transient(ConnectionError::new(ConnectionErrorKind::Other, message)),
    }
}

/// The failure of a connection whose stream met `error` after its TLS handshake. In TLS 1.3
/// the server checks the client's last flight (certificate, signature, `Finished`) once the
/// client is done with the handshake: an alert it sends then refuses that flight, whatever
/// its description (`DecryptError` for a certificate signed by an impostor of the CA).
fn refused(error: rustls::Error) -> Failure {
    match error {
        rustls::Error::AlertReceived(alert) => Failure::Fatal(ConnectionError::new(
            ConnectionErrorKind::Unauthenticated,
            format!("the server refused the client certificate: received alert {alert:?}"),
        )),
        other => classify(&other),
    }
}

impl Inner {
    pub(crate) fn new(settings: Settings) -> Result<Arc<Self>, ClientError> {
        let credentials = settings.credentials()?;
        Ok(Arc::new(Self {
            settings,
            credentials: Mutex::new(credentials),
            slot: tokio::sync::Mutex::new(Slot::default()),
            state: watch::Sender::new(ConnectionState::Connecting),
            reconnecting: AtomicBool::new(false),
            info: Mutex::new(None),
        }))
    }

    pub(crate) fn state(&self) -> watch::Receiver<ConnectionState> {
        self.state.subscribe()
    }

    /// The engine's info, as read at the last connection.
    pub(crate) fn info(&self) -> Option<Info> {
        self.info
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The current token.
    pub(crate) fn token(&self) -> Option<String> {
        self.credentials
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .token
            .clone()
    }

    fn failed(&self) -> Option<ConnectionError> {
        match &*self.state.borrow() {
            ConnectionState::Failed { error } => Some(error.clone()),
            _ => None,
        }
    }

    fn fail(&self, error: ConnectionError) {
        tracing::warn!(target: "taskfab_client", %error, "the connection has failed; `reconnect` to try again");
        self.state.send_replace(ConnectionState::Failed { error });
    }

    /// The channel to call on, connecting first if there is none.
    pub(crate) async fn channel(self: &Arc<Self>) -> Result<(Channel, u64), Unready> {
        if let Some(error) = self.failed() {
            return Err(Unready { error, fatal: true });
        }
        let mut slot = self.slot.lock().await;
        if let Some(channel) = &slot.channel {
            return Ok((channel.clone(), slot.generation));
        }
        if let Some(error) = self.failed() {
            return Err(Unready { error, fatal: true });
        }
        if self.reconnecting.load(Ordering::SeqCst) {
            let error = match &*self.state.borrow() {
                ConnectionState::Reconnecting { last_error, .. } => last_error.clone(),
                _ => ConnectionError::new(ConnectionErrorKind::Other, "reconnecting"),
            };
            return Err(Unready {
                error,
                fatal: false,
            });
        }
        match self.connect_once(&mut slot).await {
            Ok(()) => match &slot.channel {
                Some(channel) => Ok((channel.clone(), slot.generation)),
                None => Err(Unready {
                    error: ConnectionError::new(ConnectionErrorKind::Other, "no connection"),
                    fatal: false,
                }),
            },
            Err(Failure::Fatal(error)) => {
                self.fail(error.clone());
                Err(Unready { error, fatal: true })
            }
            Err(Failure::Transient(error)) => {
                drop(slot);
                self.start_reconnecting(error.clone());
                Err(Unready {
                    error,
                    fatal: false,
                })
            }
        }
    }

    /// Waits until the client is no longer reconnecting, or until `deadline`.
    pub(crate) async fn wait_ready(&self, deadline: Instant) {
        let mut state = self.state.subscribe();
        loop {
            if !matches!(
                &*state.borrow_and_update(),
                ConnectionState::Reconnecting { .. }
            ) {
                return;
            }
            match tokio::time::timeout_at(deadline, state.changed()).await {
                Ok(Ok(())) => {}
                _ => return,
            }
        }
    }

    /// The connection `generation` was lost: reconnects in the background.
    pub(crate) async fn lost(self: &Arc<Self>, generation: u64, error: ConnectionError) {
        let mut slot = self.slot.lock().await;
        if slot.generation != generation || slot.channel.is_none() {
            return;
        }
        slot.channel = None;
        drop(slot);
        if self.failed().is_none() {
            tracing::info!(target: "taskfab_client", %error, "the connection to the server was lost");
            self.start_reconnecting(error);
        }
    }

    /// The server refused `used`: reads the token file again, once. `true` when the call
    /// may be sent again with a new token; otherwise the client is `Failed`.
    pub(crate) async fn token_refused(self: &Arc<Self>, used: Option<&str>, message: &str) -> bool {
        let mut slot = self.slot.lock().await;
        if self.token().as_deref() != used {
            // Another call has already picked up a new token.
            return true;
        }
        // The connection is bound to the refused identity: a new token needs a new one.
        slot.channel = None;
        match self.rotate(used) {
            Ok(true) => true,
            Ok(false) => {
                self.fail(ConnectionError::new(
                    ConnectionErrorKind::Unauthenticated,
                    message,
                ));
                false
            }
            Err(Failure::Fatal(error) | Failure::Transient(error)) => {
                self.fail(error);
                false
            }
        }
    }

    /// Reads the token file again: `true` if it holds a new token, now the current one.
    fn rotate(&self, used: Option<&str>) -> Result<bool, Failure> {
        if !self.settings.token.can_rotate() {
            return Ok(false);
        }
        let token = self.settings.token.read().map_err(|e| {
            Failure::Fatal(ConnectionError::new(
                ConnectionErrorKind::Configuration,
                e.to_string(),
            ))
        })?;
        if token.as_deref() == used {
            return Ok(false);
        }
        tracing::info!(target: "taskfab_client", "the token file holds a new token");
        self.credentials
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .token = token;
        Ok(true)
    }

    /// Reads the token and certificate files again, then connects as if new.
    pub(crate) async fn reconnect(self: &Arc<Self>) -> Result<(), ClientError> {
        let mut slot = self.slot.lock().await;
        slot.channel = None;
        let credentials = match self.settings.credentials() {
            Ok(credentials) => credentials,
            Err(e) => {
                self.fail(ConnectionError::new(
                    ConnectionErrorKind::Configuration,
                    e.to_string(),
                ));
                return Err(e);
            }
        };
        *self
            .credentials
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = credentials;
        self.state.send_replace(ConnectionState::Connecting);
        match self.connect_once(&mut slot).await {
            Ok(()) => Ok(()),
            Err(Failure::Fatal(error)) => {
                self.fail(error.clone());
                Err(ClientError::Connection(error))
            }
            Err(Failure::Transient(error)) => {
                drop(slot);
                self.start_reconnecting(error.clone());
                Err(ClientError::Connection(error))
            }
        }
    }

    fn start_reconnecting(self: &Arc<Self>, error: ConnectionError) {
        if self.reconnecting.swap(true, Ordering::SeqCst) {
            return;
        }
        // The state changes before this returns: a call that finds no channel waits for it.
        let delay = backoff(1);
        self.state.send_replace(ConnectionState::Reconnecting {
            attempt: 1,
            next_in: delay,
            last_error: error.clone(),
        });
        tokio::spawn(supervise(Arc::downgrade(self), error, delay));
    }

    /// One connection: the stream, the channel over it, and `GetInfo`.
    async fn connect_once(self: &Arc<Self>, slot: &mut Slot) -> Result<(), Failure> {
        let timeout = self.settings.connect_timeout;
        let mut rotated = false;
        loop {
            let credentials = self
                .credentials
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let generation = slot.generation + 1;
            let fault = Fault::default();
            let io = match tokio::time::timeout(timeout, self.dial(credentials.tls.clone())).await {
                Ok(Ok(stream)) => ClientIo::new(stream, fault.clone()),
                Ok(Err(e)) => return Err(classify(&e)),
                Err(_) => {
                    return Err(Failure::Transient(ConnectionError::new(
                        ConnectionErrorKind::Other,
                        format!("no connection within {timeout:?}"),
                    )));
                }
            };
            let endpoint = tonic::transport::Endpoint::from_shared(format!(
                "http://{}",
                self.settings.endpoint.authority()
            ))
            .map_err(|e| {
                Failure::Fatal(ConnectionError::new(
                    ConnectionErrorKind::Configuration,
                    e.to_string(),
                ))
            })?
            .connect_timeout(timeout)
            .http2_keep_alive_interval(Duration::from_secs(30))
            .keep_alive_timeout(Duration::from_secs(20));
            let weak = Arc::downgrade(self);
            let closed = move || {
                if let Some(inner) = weak.upgrade() {
                    tokio::spawn(async move {
                        let error = ConnectionError::new(
                            ConnectionErrorKind::Other,
                            "the connection to the server was closed",
                        );
                        inner.lost(generation, error).await;
                    });
                }
            };
            let channel = match tokio::time::timeout(
                timeout,
                endpoint.connect_with_connector(io::once(io, closed)),
            )
            .await
            {
                Ok(Ok(channel)) => channel,
                Ok(Err(e)) => return Err(classify(&e)),
                Err(_) => {
                    return Err(Failure::Transient(ConnectionError::new(
                        ConnectionErrorKind::Other,
                        "the HTTP/2 connection was not established in time",
                    )));
                }
            };
            let mut client = client(channel.clone());
            let answer = tokio::time::timeout(
                timeout,
                client.get_info(request(
                    pb::GetInfoRequest {},
                    credentials.token.as_deref(),
                    timeout,
                )),
            )
            .await;
            let status = match answer {
                Ok(Ok(info)) => {
                    let info = check(info.into_inner())?;
                    *self.info.lock().unwrap_or_else(PoisonError::into_inner) = Some(info.clone());
                    slot.channel = Some(channel);
                    slot.generation = generation;
                    tracing::debug!(target: "taskfab_client", endpoint = ?self.settings.endpoint, "connected");
                    self.state.send_replace(ConnectionState::Connected { info });
                    return Ok(());
                }
                Ok(Err(status)) => status,
                Err(_) => {
                    return Err(Failure::Transient(ConnectionError::new(
                        ConnectionErrorKind::Other,
                        "the server did not answer GetInfo in time",
                    )));
                }
            };
            if let Some(source) = status.source()
                && let Failure::Fatal(error) = classify(source)
            {
                return Err(Failure::Fatal(error));
            }
            if let Some(tls) = fault.take() {
                return Err(refused(tls));
            }
            match status.code() {
                Code::Unauthenticated => {
                    if !rotated && self.rotate(credentials.token.as_deref())? {
                        rotated = true;
                        continue;
                    }
                    return Err(Failure::Fatal(ConnectionError::new(
                        ConnectionErrorKind::Unauthenticated,
                        status.message(),
                    )));
                }
                Code::PermissionDenied => {
                    return Err(Failure::Fatal(ConnectionError::new(
                        ConnectionErrorKind::Unauthenticated,
                        format!(
                            "the server knows this identity but gives it no role: {}",
                            status.message()
                        ),
                    )));
                }
                _ => {
                    return Err(Failure::Transient(ConnectionError::new(
                        ConnectionErrorKind::Other,
                        format!("GetInfo failed: {}", status.message()),
                    )));
                }
            }
        }
    }

    async fn dial(&self, tls: Option<Arc<ClientConfig>>) -> std::io::Result<Stream> {
        match &self.settings.endpoint {
            Endpoint::Tls { host, port } => {
                let tcp = TcpStream::connect((host.as_str(), *port)).await?;
                let _ = tcp.set_nodelay(true);
                let name = ServerName::try_from(host.clone()).map_err(std::io::Error::other)?;
                let config = tls.ok_or_else(|| std::io::Error::other("no TLS configuration"))?;
                let stream = tokio_rustls::TlsConnector::from(config)
                    .connect(name, tcp)
                    .await?;
                Ok(Stream::Tls(Box::new(stream)))
            }
            Endpoint::Plain(addr) => {
                let tcp = TcpStream::connect(addr).await?;
                let _ = tcp.set_nodelay(true);
                Ok(Stream::Tcp(tcp))
            }
            #[cfg(unix)]
            Endpoint::Unix(path) => Ok(Stream::Unix(tokio::net::UnixStream::connect(path).await?)),
            #[cfg(not(unix))]
            Endpoint::Unix(_) => Err(std::io::Error::other(
                "Unix domain sockets are not supported on this platform",
            )),
            Endpoint::InProcess(connect) => Ok(Stream::Duplex(connect().await?)),
        }
    }
}

/// A gRPC client over `channel`.
pub(crate) fn client(channel: Channel) -> EngineClient<Channel> {
    EngineClient::new(channel)
        .max_decoding_message_size(MAX_RESPONSE_BYTES)
        .max_encoding_message_size(MAX_REQUEST_BYTES)
}

/// The engine's info, if the server speaks the client's major protocol version.
fn check(message: pb::Info) -> Result<Info, Failure> {
    let server = message.protocol_version.clone();
    let client = taskfab_protocol::PROTOCOL_VERSION;
    let major = taskfab_protocol::protocol_major;
    if major(&server).is_none() || major(&server) != major(client) {
        return Err(Failure::Fatal(ConnectionError::new(
            ConnectionErrorKind::Incompatible {
                server: server.clone(),
                client: client.to_owned(),
            },
            format!("the server speaks protocol {server}, this client {client}"),
        )));
    }
    Info::from_proto(message).map_err(|e| {
        Failure::Fatal(ConnectionError::new(
            ConnectionErrorKind::Other,
            format!("the server's info cannot be read: {e}"),
        ))
    })
}

/// Reconnects with the backoff until connected, failed, or the client is dropped.
async fn supervise(inner: Weak<Inner>, mut last_error: ConnectionError, first: Duration) {
    let mut attempt = 1;
    let mut delay = first;
    loop {
        if attempt > 1 {
            delay = backoff(attempt);
            let Some(inner) = inner.upgrade() else {
                return;
            };
            inner.state.send_replace(ConnectionState::Reconnecting {
                attempt,
                next_in: delay,
                last_error: last_error.clone(),
            });
        }
        tokio::time::sleep(delay).await;
        let Some(inner) = inner.upgrade() else {
            return;
        };
        let mut slot = inner.slot.lock().await;
        if slot.channel.is_some() || inner.failed().is_some() {
            inner.reconnecting.store(false, Ordering::SeqCst);
            return;
        }
        match inner.connect_once(&mut slot).await {
            Ok(()) => {
                inner.reconnecting.store(false, Ordering::SeqCst);
                return;
            }
            Err(Failure::Fatal(error)) => {
                inner.fail(error);
                inner.reconnecting.store(false, Ordering::SeqCst);
                return;
            }
            Err(Failure::Transient(error)) => {
                tracing::debug!(target: "taskfab_client", %error, attempt, "reconnection failed");
                last_error = error;
                attempt = attempt.saturating_add(1);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_backoff_doubles_up_to_thirty_seconds_with_jitter() {
        for _ in 0..100 {
            let first = backoff(1).as_secs_f64();
            assert!((0.4..=0.6).contains(&first), "{first}");
            let third = backoff(3).as_secs_f64();
            assert!((1.6..=2.4).contains(&third), "{third}");
            let late = backoff(50).as_secs_f64();
            assert!((24.0..=36.0).contains(&late), "{late}");
        }
    }

    #[test]
    fn a_server_of_another_major_version_is_incompatible() {
        for version in ["2.0", "0.9", "", "one"] {
            let message = pb::Info {
                protocol_version: version.to_owned(),
                ..pb::Info::default()
            };
            let Err(Failure::Fatal(error)) = check(message) else {
                panic!("protocol {version:?} was accepted");
            };
            assert!(
                matches!(
                    &error.kind,
                    ConnectionErrorKind::Incompatible { server, .. } if server == version
                ),
                "{error}"
            );
        }
    }
}
