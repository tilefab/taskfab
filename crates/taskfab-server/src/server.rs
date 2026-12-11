//! The server: its builder, its listeners, and the handle of a running server
//! (TRANSPORT §8).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use taskfab_api::EngineApi;
use taskfab_protocol::pb::engine_server::EngineServer;
use tokio::io::DuplexStream;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;

use crate::audit::{AuditSink, Auditor};
use crate::auth::identity::cert_identity;
use crate::auth::roles::RoleMap;
use crate::auth::tokens::TokenStore;
use crate::auth::{AuthState, AuthTables, CertField};
use crate::conn::{Conn, PeerInfo, Transport};
use crate::error::ServerError;
use crate::limits::{Budgets, Pool, ServerLimits};
use crate::service::{EngineService, Shared};
use crate::tls::TlsConfig;

/// A gRPC server for an `EngineApi`.
pub struct Server {
    config: Config,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Server")
            .field("tcp", &self.config.tcp)
            .field("unix", &self.config.unix)
            .finish_non_exhaustive()
    }
}

struct Config {
    api: Arc<dyn EngineApi>,
    tcp: Vec<SocketAddr>,
    unix: Option<PathBuf>,
    unix_trust: bool,
    unix_group: Option<u32>,
    memory: bool,
    tls: Option<TlsConfig>,
    tokens: Option<TokenStore>,
    roles: RoleMap,
    cors: Vec<String>,
    limits: ServerLimits,
    audit: Option<Arc<dyn AuditSink>>,
    insecure_loopback: bool,
}

/// Builds a [`Server`].
pub struct ServerBuilder {
    config: Config,
}

impl std::fmt::Debug for ServerBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerBuilder")
            .field("tcp", &self.config.tcp)
            .field("unix", &self.config.unix)
            .finish_non_exhaustive()
    }
}

impl Server {
    /// A builder for a server of `api`.
    pub fn builder(api: Arc<dyn EngineApi>) -> ServerBuilder {
        ServerBuilder {
            config: Config {
                api,
                tcp: Vec::new(),
                unix: None,
                unix_trust: false,
                unix_group: None,
                memory: false,
                tls: None,
                tokens: None,
                roles: RoleMap::default(),
                cors: Vec::new(),
                limits: ServerLimits::default(),
                audit: None,
                insecure_loopback: false,
            },
        }
    }
}

impl ServerBuilder {
    /// Listens on a TCP address (IPv4 or IPv6); port 0 picks a free port.
    #[must_use]
    pub fn listen_tcp(mut self, addr: SocketAddr) -> Self {
        self.config.tcp.push(addr);
        self
    }

    /// Listens on a Unix domain socket (Unix only): needs `unix_socket_local_trust`.
    #[must_use]
    pub fn listen_unix(mut self, path: impl Into<PathBuf>) -> Self {
        self.config.unix = Some(path.into());
        self
    }

    /// Trusts the kernel's credentials of Unix socket peers: the identity `uid:<n>`, no
    /// token, no TLS. Off by default.
    #[must_use]
    pub fn unix_socket_local_trust(mut self, on: bool) -> Self {
        self.config.unix_trust = on;
        self
    }

    /// Makes the Unix socket `0660`, owned by this group id, instead of `0600`.
    #[must_use]
    pub fn unix_socket_group(mut self, gid: u32) -> Self {
        self.config.unix_group = Some(gid);
        self
    }

    /// Accepts in-process connections from [`ServerHandle::connect_in_memory`], treated as
    /// plaintext loopback connections: they need tokens.
    #[must_use]
    pub fn listen_in_memory(mut self) -> Self {
        self.config.memory = true;
        self
    }

    /// TLS for the TCP listeners.
    #[must_use]
    pub fn tls(mut self, tls: TlsConfig) -> Self {
        self.config.tls = Some(tls);
        self
    }

    /// The bearer tokens the server accepts.
    #[must_use]
    pub fn tokens(mut self, tokens: TokenStore) -> Self {
        self.config.tokens = Some(tokens);
        self
    }

    /// The role map: without one, every call is refused.
    #[must_use]
    pub fn roles(mut self, roles: RoleMap) -> Self {
        self.config.roles = roles;
        self
    }

    /// The origins allowed to call from a browser (gRPC-Web); none by default.
    #[must_use]
    pub fn cors_origins<I, S>(mut self, origins: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.config.cors = origins.into_iter().map(Into::into).collect();
        self
    }

    /// The server's limits.
    #[must_use]
    pub fn limits(mut self, limits: ServerLimits) -> Self {
        self.config.limits = limits;
        self
    }

    /// Sends the audit records to `sink` too, independently of the `tracing` filters.
    #[must_use]
    pub fn audit_sink(mut self, sink: impl AuditSink) -> Self {
        self.config.audit = Some(Arc::new(sink));
        self
    }

    /// Accepts plaintext TCP on loopback addresses only, with tokens. Off by default.
    #[must_use]
    pub fn allow_insecure_loopback(mut self, on: bool) -> Self {
        self.config.insecure_loopback = on;
        self
    }

    /// Checks the configuration (TRANSPORT §6.1, §8): every listener has the
    /// authentication it needs, and there is at least one.
    pub fn build(self) -> Result<Server, ServerError> {
        let c = &self.config;
        c.limits
            .check()
            .map_err(|reason| ServerError::config("limits", reason))?;
        if c.tcp.is_empty() && c.unix.is_none() && !c.memory {
            return Err(ServerError::NoListener);
        }
        let tokens = c.tokens.is_some();
        for addr in &c.tcp {
            let listener = addr.to_string();
            match &c.tls {
                Some(tls) => {
                    if !tls.has_client_ca() && !tokens {
                        return Err(ServerError::Listener {
                            listener,
                            reason: "a TCP listener needs mutual TLS (a client CA) or tokens"
                                .to_owned(),
                        });
                    }
                }
                None if !c.insecure_loopback => {
                    return Err(ServerError::Listener {
                        listener,
                        reason: "a TCP listener needs TLS; plaintext is allowed only on loopback with allow_insecure_loopback".to_owned(),
                    });
                }
                None if !addr.ip().is_loopback() => {
                    return Err(ServerError::Listener {
                        listener,
                        reason: "allow_insecure_loopback accepts loopback addresses only"
                            .to_owned(),
                    });
                }
                None if !tokens => {
                    return Err(ServerError::Listener {
                        listener,
                        reason: "a plaintext loopback listener needs tokens".to_owned(),
                    });
                }
                None => {}
            }
        }
        if let Some(path) = &c.unix {
            if cfg!(not(unix)) {
                return Err(ServerError::Listener {
                    listener: path.display().to_string(),
                    reason: "Unix domain sockets are not supported on this platform".to_owned(),
                });
            }
            if !c.unix_trust {
                return Err(ServerError::Listener {
                    listener: path.display().to_string(),
                    reason: "a Unix listener needs unix_socket_local_trust".to_owned(),
                });
            }
        }
        if c.memory && !tokens {
            return Err(ServerError::Listener {
                listener: "in memory".to_owned(),
                reason: "in-process connections need tokens".to_owned(),
            });
        }
        for origin in &c.cors {
            if origin.parse::<tonic::codegen::http::HeaderValue>().is_err()
                || !origin.contains("://")
            {
                return Err(ServerError::config(
                    "cors_origins",
                    format!("{origin:?} is not an origin"),
                ));
            }
        }
        if let Some(tls) = &c.tls {
            tls.server_config(tokens, cfg!(feature = "web"))?;
        }
        Ok(Server {
            config: self.config,
        })
    }
}

/// A running server.
pub struct ServerHandle {
    shared: Arc<Shared>,
    stop: watch::Sender<bool>,
    incoming: mpsc::Sender<Result<Conn, std::io::Error>>,
    memory: bool,
    serve: Option<JoinHandle<()>>,
    listeners: Vec<JoinHandle<()>>,
    addrs: Vec<SocketAddr>,
    unix: Option<PathBuf>,
}

impl std::fmt::Debug for ServerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerHandle")
            .field("addrs", &self.addrs)
            .field("unix", &self.unix)
            .finish_non_exhaustive()
    }
}

impl Server {
    /// Binds the listeners and starts serving; returns once listening. Runs on the
    /// current tokio runtime.
    pub async fn start(self) -> Result<ServerHandle, ServerError> {
        let c = self.config;
        let (stop, stopped) = watch::channel(false);
        let auth = AuthState::new(AuthTables {
            tokens: c.tokens.clone().unwrap_or_default(),
            roles: c.roles.clone(),
        });
        let budgets = Budgets::new(c.limits.clone());
        let auditor = Auditor::start(
            c.audit.clone(),
            c.limits.audit_queue,
            c.limits.audit_counters,
        );
        let shared = Arc::new(Shared::new(
            Arc::clone(&c.api),
            auth,
            Arc::clone(&budgets),
            auditor,
            c.limits.clone(),
            cfg!(feature = "web"),
            stopped.clone(),
        ));
        let (incoming, conns) = mpsc::channel(64);
        let mut listeners = Vec::new();
        let mut addrs = Vec::new();

        let tls = match &c.tls {
            Some(tls) => Some((
                tokio_rustls::TlsAcceptor::from(
                    tls.server_config(c.tokens.is_some(), cfg!(feature = "web"))?,
                ),
                tls.identity_field(),
            )),
            None => None,
        };
        for addr in &c.tcp {
            let listener = TcpListener::bind(addr)
                .await
                .map_err(|e| ServerError::io(addr.to_string(), &e))?;
            addrs.push(
                listener
                    .local_addr()
                    .map_err(|e| ServerError::io(addr.to_string(), &e))?,
            );
            listeners.push(tokio::spawn(accept_tcp(
                listener,
                tls.clone(),
                Arc::clone(&budgets),
                c.limits.handshake_timeout,
                incoming.clone(),
                stopped.clone(),
            )));
        }
        #[cfg(unix)]
        if let Some(path) = &c.unix {
            let listener = unix::bind(path, c.unix_group)?;
            listeners.push(tokio::spawn(unix::accept(
                listener,
                Arc::clone(&budgets),
                incoming.clone(),
                stopped.clone(),
            )));
        }

        let service = EngineServer::new(EngineService::new(Arc::clone(&shared)))
            .max_decoding_message_size(c.limits.max_request_bytes)
            .max_encoding_message_size(c.limits.max_response_bytes);
        #[allow(unused_mut)]
        let mut builder = tonic::transport::Server::builder()
            .http2_keepalive_interval(Some(Duration::from_secs(30)))
            .http2_keepalive_timeout(Some(Duration::from_secs(20)))
            .max_concurrent_streams(Some(c.limits.streams_per_connection));
        let mut signal = stopped.clone();
        let shutdown = async move {
            let _ = signal.wait_for(|stop| *stop).await;
        };
        let conns = ReceiverStream::new(conns);
        #[cfg(feature = "web")]
        let serve = {
            let layers = tower::ServiceBuilder::new()
                .layer(crate::web::cors(&c.cors))
                .layer(tower::util::MapRequestLayer::new(
                    crate::web::mark as fn(_) -> _,
                ))
                .layer(tonic_web::GrpcWebLayer::new());
            let router = builder
                .accept_http1(true)
                .layer(layers)
                .add_service(service);
            tokio::spawn(async move {
                if let Err(e) = router.serve_with_incoming_shutdown(conns, shutdown).await {
                    tracing::error!(target: "taskfab_server", error = %e, "the server stopped with an error");
                }
            })
        };
        #[cfg(not(feature = "web"))]
        let serve = {
            let router = builder.add_service(service);
            tokio::spawn(async move {
                if let Err(e) = router.serve_with_incoming_shutdown(conns, shutdown).await {
                    tracing::error!(target: "taskfab_server", error = %e, "the server stopped with an error");
                }
            })
        };
        Ok(ServerHandle {
            shared,
            stop,
            incoming,
            memory: c.memory,
            serve: Some(serve),
            listeners,
            addrs,
            unix: c.unix,
        })
    }
}

impl ServerHandle {
    /// The TCP addresses the server listens on, in the order of `listen_tcp`.
    pub fn local_addrs(&self) -> &[SocketAddr] {
        &self.addrs
    }

    /// Reads `tokens.toml` and `roles.toml` again and swaps them together, atomically: if
    /// either is invalid, neither changes, and the error is logged and returned.
    pub fn reload_auth(&self) -> Result<(), ServerError> {
        self.shared.auth.reload().inspect_err(|e| {
            tracing::error!(target: "taskfab_server", error = %e, "reload_auth failed: tokens and roles are unchanged");
        })
    }

    /// An in-process connection to the server, treated as a plaintext loopback connection
    /// (it needs a token): for tests and for embedding a client in the same process.
    pub async fn connect_in_memory(&self) -> Result<DuplexStream, ServerError> {
        if !self.memory {
            return Err(ServerError::config(
                "connect_in_memory",
                "the server was built without listen_in_memory",
            ));
        }
        let slot = self
            .shared
            .budgets
            .connect(Pool::Local, None)
            .map_err(|e| {
                ServerError::config("connect_in_memory", format!("limit reached: {}", e.0))
            })?;
        let (client, server) = tokio::io::duplex(1 << 16);
        let info = PeerInfo {
            peer: "local".to_owned(),
            transport: Transport::Memory,
            cert: None,
            slot: Arc::new(slot),
            activity: self.shared.budgets.activity(),
        };
        self.incoming
            .send(Ok(Conn::memory(server, info)))
            .await
            .map_err(|_| ServerError::config("connect_in_memory", "the server has stopped"))?;
        Ok(client)
    }

    /// Stops accepting, ends the open streams, and waits up to `grace` for the calls in
    /// progress; the rest are cut.
    pub async fn shutdown(mut self, grace: Duration) {
        let _ = self.stop.send(true);
        for listener in self.listeners.drain(..) {
            listener.abort();
        }
        if let Some(serve) = self.serve.take() {
            let abort = serve.abort_handle();
            if tokio::time::timeout(grace, serve).await.is_err() {
                // Each connection is served by a task of its own: close them, so that the
                // calls still in progress are cut.
                self.shared.budgets.close_all();
                abort.abort();
            }
        }
        #[cfg(unix)]
        if let Some(path) = &self.unix {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        for listener in &self.listeners {
            listener.abort();
        }
    }
}

/// Accepts TCP connections: admits each in its pool, then does the TLS handshake (bounded
/// in time) off the accept loop.
async fn accept_tcp(
    listener: TcpListener,
    tls: Option<(tokio_rustls::TlsAcceptor, CertField)>,
    budgets: Arc<Budgets>,
    handshake: Duration,
    incoming: mpsc::Sender<Result<Conn, std::io::Error>>,
    mut stopped: watch::Receiver<bool>,
) {
    loop {
        let (stream, peer) = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(e) => {
                    tracing::debug!(target: "taskfab_server", error = %e, "accept failed");
                    continue;
                }
            },
            _ = stopped.changed() => break,
        };
        let local = peer.ip().is_loopback();
        let pool = if local { Pool::Local } else { Pool::Remote };
        let slot = match budgets.connect(pool, (!local).then_some(peer.ip())) {
            Ok(slot) => Arc::new(slot),
            Err(e) => {
                tracing::debug!(target: "taskfab_server", %peer, limit = e.0, "connection refused");
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        match &tls {
            None => {
                let info = PeerInfo {
                    peer: peer.to_string(),
                    transport: Transport::Loopback,
                    cert: None,
                    slot,
                    activity: budgets.activity(),
                };
                if incoming.send(Ok(Conn::tcp(stream, info))).await.is_err() {
                    break;
                }
            }
            Some((acceptor, field)) => {
                let acceptor = acceptor.clone();
                let field = *field;
                let incoming = incoming.clone();
                let budgets = Arc::clone(&budgets);
                tokio::spawn(async move {
                    let accept = acceptor.accept(stream).into_fallible();
                    let tls = match tokio::time::timeout(handshake, accept).await {
                        Ok(Ok(tls)) => tls,
                        Ok(Err((e, stream))) => {
                            tracing::debug!(target: "taskfab_server", %peer, error = %e, "TLS handshake failed");
                            linger(stream).await;
                            return;
                        }
                        Err(_) => {
                            tracing::debug!(target: "taskfab_server", %peer, "TLS handshake timed out");
                            return;
                        }
                    };
                    let cert = tls
                        .get_ref()
                        .1
                        .peer_certificates()
                        .and_then(|chain| chain.first())
                        .map(|der| cert_identity(der, field));
                    let info = PeerInfo {
                        peer: peer.to_string(),
                        transport: Transport::Tls,
                        cert,
                        slot,
                        activity: budgets.activity(),
                    };
                    let _ = incoming.send(Ok(Conn::tls(tls, info))).await;
                });
            }
        }
    }
}

/// How long a refused connection is drained before it is closed.
const LINGER: Duration = Duration::from_secs(1);

/// Closes a connection whose TLS handshake failed so that the client reads the alert: in
/// TLS 1.3 the client has already sent its first request when the server refuses its
/// certificate, and closing a socket with unread data resets it, which can destroy the
/// alert before the client reads it. The write side is shut first, then what the client
/// sends is drained until it closes, for at most [`LINGER`].
async fn linger(mut stream: tokio::net::TcpStream) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let _ = stream.shutdown().await;
    let _ = tokio::time::timeout(LINGER, async {
        let mut buffer = [0u8; 4096];
        while matches!(stream.read(&mut buffer).await, Ok(n) if n > 0) {}
    })
    .await;
}

#[cfg(unix)]
mod unix {
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};
    use std::path::Path;

    use tokio::net::UnixListener;

    use super::*;

    /// Binds the socket at `path`: its directory must not be writable by others; an
    /// existing socket is replaced only if no process answers on it. Mode `0600`, or
    /// `0660` with the group `gid`.
    pub(super) fn bind(path: &Path, gid: Option<u32>) -> Result<UnixListener, ServerError> {
        let item = path.display().to_string();
        let dir = match path.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir,
            _ => Path::new("."),
        };
        let mode = std::fs::metadata(dir)
            .map_err(|e| ServerError::io(dir.display().to_string(), &e))?
            .permissions()
            .mode();
        if mode & 0o002 != 0 {
            return Err(ServerError::config(
                &item,
                format!("the directory {} is writable by others", dir.display()),
            ));
        }
        if let Ok(meta) = std::fs::symlink_metadata(path) {
            if !meta.file_type().is_socket() {
                return Err(ServerError::config(
                    &item,
                    "a file that is not a socket is in the way",
                ));
            }
            if std::os::unix::net::UnixStream::connect(path).is_ok() {
                return Err(ServerError::config(
                    &item,
                    "another process answers on this socket",
                ));
            }
            std::fs::remove_file(path).map_err(|e| ServerError::io(&item, &e))?;
        }
        // Bound under a temporary name, given its mode, then renamed: the socket is never
        // reachable with the mode the umask gave it.
        let name = path
            .file_name()
            .map_or_else(|| "socket".into(), |n| n.to_string_lossy());
        let staging = dir.join(format!(".{name}.{}.tmp", std::process::id()));
        let _ = std::fs::remove_file(&staging);
        let listener = UnixListener::bind(&staging).map_err(|e| ServerError::io(&item, &e))?;
        let ready = (|| {
            let mode = if gid.is_some() { 0o660 } else { 0o600 };
            std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(mode))?;
            if let Some(gid) = gid {
                std::os::unix::fs::chown(&staging, None, Some(gid))?;
            }
            std::fs::rename(&staging, path)
        })();
        if let Err(e) = ready {
            let _ = std::fs::remove_file(&staging);
            return Err(ServerError::io(&item, &e));
        }
        Ok(listener)
    }

    pub(super) async fn accept(
        listener: UnixListener,
        budgets: Arc<Budgets>,
        incoming: mpsc::Sender<Result<Conn, std::io::Error>>,
        mut stopped: watch::Receiver<bool>,
    ) {
        loop {
            let stream = tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => stream,
                    Err(e) => {
                        tracing::debug!(target: "taskfab_server", error = %e, "accept failed");
                        continue;
                    }
                },
                _ = stopped.changed() => break,
            };
            let Ok(cred) = stream.peer_cred() else {
                tracing::debug!(target: "taskfab_server", "the peer's credentials cannot be read");
                continue;
            };
            let Ok(slot) = budgets.connect(Pool::Local, None) else {
                continue;
            };
            let info = PeerInfo {
                peer: "unix".to_owned(),
                transport: Transport::Unix(cred.uid()),
                cert: None,
                slot: Arc::new(slot),
                activity: budgets.activity(),
            };
            if incoming.send(Ok(Conn::unix(stream, info))).await.is_err() {
                break;
            }
        }
    }
}
