//! A gRPC client of a taskfab engine served by `taskfab-server`: it implements
//! [`EngineApi`], so that a view works the same over the network as in process.
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use std::time::Duration;
//! use taskfab_client::{Client, PqPolicy};
//!
//! let client = Client::builder("https://engine.example:7443")
//!     .ca_pem_file("ca.crt")?
//!     .token_file("/home/me/.config/engine/token")?
//!     .pq_key_exchange(PqPolicy::Prefer)
//!     .connect_timeout(Duration::from_secs(10))
//!     .build()?;
//! let api = client.api();
//! # Ok(()) }
//! ```
//!
//! The connection is made at the first call, checked with `GetInfo` (a different major
//! protocol version is fatal), and made again with a backoff after a loss. A fatal error
//! (a refused identity, a server certificate that cannot be verified, an incompatible
//! version) leaves the client [`ConnectionState::Failed`] until [`Client::reconnect`].

#![forbid(unsafe_code)]

mod api;
mod connection;
mod credentials;
mod endpoint;
mod error;
mod io;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use taskfab_api::{EngineApi, Info};
pub use taskfab_mirror::{ConnectionError, ConnectionErrorKind, ConnectionState};
pub use taskfab_protocol::PqPolicy;
use tokio::io::DuplexStream;
use tokio::sync::watch;

use crate::connection::{Inner, Settings};
use crate::credentials::{Pem, TlsSettings, TokenSource};
use crate::endpoint::Endpoint;
pub use crate::error::ClientError;

/// The default time to establish a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// A client of a remote engine. Cheap to clone; the connection is shared.
#[derive(Debug, Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

impl Client {
    /// A client of the engine at `endpoint`: `https://host:port`, `http://` towards a
    /// loopback address, or `unix:///path` (Unix only).
    pub fn builder(endpoint: &str) -> ClientBuilder {
        ClientBuilder::new(Endpoint::parse(endpoint))
    }

    /// A client whose connections are made by `connect` in the same process, such as
    /// `taskfab-server`'s `ServerHandle::connect_in_memory`; treated as a loopback
    /// connection (a token is sent).
    pub fn in_process<F, Fut>(connect: F) -> ClientBuilder
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::io::Result<DuplexStream>> + Send + 'static,
    {
        ClientBuilder::new(Ok(Endpoint::InProcess(Arc::new(move || {
            Box::pin(connect())
        }))))
    }

    /// The engine API over this client.
    pub fn api(&self) -> Arc<dyn EngineApi> {
        Arc::new(api::Api(Arc::clone(&self.inner)))
    }

    /// The state of the connection.
    pub fn state(&self) -> watch::Receiver<ConnectionState> {
        self.inner.state()
    }

    /// Connects now and checks the server's version, instead of at the first call.
    pub async fn connect(&self) -> Result<(), ClientError> {
        self.inner
            .channel()
            .await
            .map(drop)
            .map_err(|unready| ClientError::Connection(unready.error))
    }

    /// Reads the token file and the certificate files again, then connects as if new: the
    /// way out of `Failed` after a token, a certificate or the server was replaced.
    pub async fn reconnect(&self) -> Result<(), ClientError> {
        self.inner.reconnect().await
    }

    /// The engine's info, as read at the last connection.
    pub fn info(&self) -> Option<Info> {
        self.inner.info()
    }

    /// The capabilities of the engine and server, as read at the last connection; empty
    /// before the first.
    pub fn capabilities(&self) -> Vec<String> {
        self.inner
            .info()
            .map(|i| i.capabilities)
            .unwrap_or_default()
    }
}

/// The configuration of a [`Client`].
#[derive(Debug)]
pub struct ClientBuilder {
    endpoint: Result<Endpoint, ClientError>,
    token: TokenSource,
    tls: TlsSettings,
    connect_timeout: Duration,
}

impl ClientBuilder {
    fn new(endpoint: Result<Endpoint, ClientError>) -> Self {
        Self {
            endpoint,
            token: TokenSource::None,
            tls: TlsSettings::default(),
            connect_timeout: CONNECT_TIMEOUT,
        }
    }

    /// The CAs the server's certificate must chain to, from a PEM file (default: the
    /// system's roots).
    pub fn ca_pem_file(mut self, path: impl AsRef<Path>) -> Result<Self, ClientError> {
        let path = path.as_ref();
        readable(path)?;
        self.tls.ca = Some(Pem::File(path.to_owned()));
        Ok(self)
    }

    /// The CAs the server's certificate must chain to, as PEM text.
    #[must_use]
    pub fn ca_pem(mut self, pem: &[u8]) -> Self {
        self.tls.ca = Some(Pem::Text(pem.to_vec()));
        self
    }

    /// A client certificate chain and its key, from PEM files: mutual TLS.
    pub fn client_cert_pem_files(
        mut self,
        cert: impl AsRef<Path>,
        key: impl AsRef<Path>,
    ) -> Result<Self, ClientError> {
        let (cert, key) = (cert.as_ref(), key.as_ref());
        readable(cert)?;
        readable(key)?;
        self.tls.client = Some((Pem::File(cert.to_owned()), Pem::File(key.to_owned())));
        Ok(self)
    }

    /// A client certificate chain and its key, as PEM text.
    #[must_use]
    pub fn client_cert_pem(mut self, cert: &[u8], key: &[u8]) -> Self {
        self.tls.client = Some((Pem::Text(cert.to_vec()), Pem::Text(key.to_vec())));
        self
    }

    /// A bearer token from a file: never expanded, refused on Unix when group or others
    /// can read it. It is read again on `reconnect`, and once when the server refuses it.
    pub fn token_file(mut self, path: impl Into<PathBuf>) -> Result<Self, ClientError> {
        let source = TokenSource::File(path.into());
        source.read()?;
        self.token = source;
        Ok(self)
    }

    /// A bearer token from a variable of the environment, read once.
    pub fn token_env(mut self, name: &str) -> Result<Self, ClientError> {
        let source = TokenSource::Env(name.to_owned());
        source.read()?;
        self.token = source;
        Ok(self)
    }

    /// The post-quantum policy of the key exchange (default `Prefer`).
    #[must_use]
    pub fn pq_key_exchange(mut self, policy: PqPolicy) -> Self {
        self.tls.pq = policy;
        self
    }

    /// The time to establish a connection (default 10 s).
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// The client. It does not connect: the first call does, or [`Client::connect`].
    pub fn build(self) -> Result<Client, ClientError> {
        let endpoint = self.endpoint?;
        let invalid = |reason: &str| ClientError::InvalidEndpoint {
            endpoint: format!("{endpoint:?}"),
            reason: reason.to_owned(),
        };
        if endpoint.is_unix() && self.token != TokenSource::None {
            return Err(invalid("a call on the Unix socket carries no token"));
        }
        if !endpoint.is_tls() && (self.tls.client.is_some() || self.tls.ca.is_some()) {
            return Err(invalid("certificates need an `https://` endpoint"));
        }
        if let Endpoint::Tls { host, .. } = &endpoint {
            rustls::pki_types::ServerName::try_from(host.as_str())
                .map_err(|e| invalid(&format!("the host is not a server name: {e}")))?;
        }
        let inner = Inner::new(Settings {
            endpoint,
            token: self.token,
            tls: self.tls,
            connect_timeout: self.connect_timeout,
        })?;
        Ok(Client { inner })
    }
}

fn readable(path: &Path) -> Result<(), ClientError> {
    std::fs::metadata(path)
        .map(drop)
        .map_err(|e| ClientError::Certificate {
            path: path.to_owned(),
            reason: e.to_string(),
        })
}
