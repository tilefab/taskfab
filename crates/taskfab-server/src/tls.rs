//! TLS (TRANSPORT §5): TLS 1.3 only, through `rustls` with the `aws-lc-rs` provider; the
//! hybrid post-quantum group X25519MLKEM768 first; mutual TLS when a client CA is given;
//! ALPN `h2`, and `http/1.1` when gRPC-Web is served; the certificate from a
//! [`CertificateSource`], read at every handshake.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use rustls::crypto::aws_lc_rs::{self, kx_group};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::{RootCertStore, ServerConfig};
pub use taskfab_protocol::PqPolicy;

use crate::auth::CertField;
use crate::error::ServerError;

/// A server certificate: its chain and the private key that matches it.
#[derive(Clone)]
pub struct ServerCertificate {
    key: Arc<CertifiedKey>,
}

impl fmt::Debug for ServerCertificate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerCertificate")
            .field("chain", &self.key.cert.len())
            .finish_non_exhaustive()
    }
}

impl ServerCertificate {
    /// A chain and its private key, from PEM files. On Unix, a key file readable by group
    /// or others is refused.
    pub fn from_pem_files(
        cert: impl AsRef<Path>,
        key: impl AsRef<Path>,
    ) -> Result<Self, ServerError> {
        let (cert, key) = (cert.as_ref(), key.as_ref());
        let cert_pem =
            std::fs::read(cert).map_err(|e| ServerError::io(cert.display().to_string(), &e))?;
        let key_pem = crate::files::read_private(key)?;
        Self::from_pem(&cert_pem, key_pem.as_bytes()).map_err(|e| match e {
            ServerError::Config { reason, .. } => {
                ServerError::config(format!("{} / {}", cert.display(), key.display()), reason)
            }
            other => other,
        })
    }

    /// A chain and its private key, as PEM text; the key must match the first certificate.
    pub fn from_pem(cert_pem: &[u8], key_pem: &[u8]) -> Result<Self, ServerError> {
        let chain = CertificateDer::pem_slice_iter(cert_pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| ServerError::config("server certificate", e.to_string()))?;
        if chain.is_empty() {
            return Err(ServerError::config(
                "server certificate",
                "no certificate in the PEM text",
            ));
        }
        let key = PrivateKeyDer::from_pem_slice(key_pem)
            .map_err(|e| ServerError::config("server private key", e.to_string()))?;
        let key = CertifiedKey::from_der(chain, key, &aws_lc_rs::default_provider())
            .map_err(|e| ServerError::config("server certificate", e.to_string()))?;
        Ok(Self { key: Arc::new(key) })
    }
}

/// Where the TLS listeners take the server's certificate, at every handshake.
///
/// [`TlsConfig::from_pem_files`] gives a fixed one: a new certificate then needs a
/// restart. An application that renews its certificate gives its own source, which returns
/// the current one; connections already open keep theirs.
pub trait CertificateSource: Send + Sync + 'static {
    /// The certificate for a new connection.
    fn current(&self) -> ServerCertificate;
}

impl CertificateSource for ServerCertificate {
    fn current(&self) -> ServerCertificate {
        self.clone()
    }
}

/// The `rustls` side of a [`CertificateSource`].
struct Resolver(Arc<dyn CertificateSource>);

impl fmt::Debug for Resolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Resolver")
    }
}

impl ResolvesServerCert for Resolver {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.0.current().key)
    }
}

/// The TLS configuration of the TCP listeners.
pub struct TlsConfig {
    source: Arc<dyn CertificateSource>,
    client_ca: Option<RootCertStore>,
    pq: PqPolicy,
    field: CertField,
}

impl fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsConfig")
            .field(
                "client_ca",
                &self.client_ca.as_ref().map(RootCertStore::len),
            )
            .field("pq", &self.pq)
            .field("field", &self.field)
            .finish_non_exhaustive()
    }
}

impl TlsConfig {
    /// The server's certificate chain and private key, from PEM files.
    pub fn from_pem_files(
        cert: impl AsRef<Path>,
        key: impl AsRef<Path>,
    ) -> Result<Self, ServerError> {
        Ok(Self::from_source(ServerCertificate::from_pem_files(
            cert, key,
        )?))
    }

    /// The server's certificate chain and private key, as PEM text.
    pub fn from_pem(cert_pem: &[u8], key_pem: &[u8]) -> Result<Self, ServerError> {
        Ok(Self::from_source(ServerCertificate::from_pem(
            cert_pem, key_pem,
        )?))
    }

    /// The server's certificate from `source`, read at every handshake.
    pub fn from_source(source: impl CertificateSource) -> Self {
        Self {
            source: Arc::new(source),
            client_ca: None,
            pq: PqPolicy::default(),
            field: CertField::default(),
        }
    }

    /// Enables mutual TLS: clients present a certificate signed by a CA of this PEM file.
    pub fn client_ca(self, path: impl AsRef<Path>) -> Result<Self, ServerError> {
        let path = path.as_ref();
        let pem =
            std::fs::read(path).map_err(|e| ServerError::io(path.display().to_string(), &e))?;
        self.client_ca_pem(&pem)
    }

    /// Enables mutual TLS with the CAs of this PEM text.
    pub fn client_ca_pem(mut self, pem: &[u8]) -> Result<Self, ServerError> {
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(pem) {
            let cert = cert.map_err(|e| ServerError::config("client CA", e.to_string()))?;
            roots
                .add(cert)
                .map_err(|e| ServerError::config("client CA", e.to_string()))?;
        }
        if roots.is_empty() {
            return Err(ServerError::config(
                "client CA",
                "no certificate in the PEM text",
            ));
        }
        self.client_ca = Some(roots);
        Ok(self)
    }

    /// The post-quantum policy: `Prefer` (the default) or `Require`.
    #[must_use]
    pub fn pq_key_exchange(mut self, policy: PqPolicy) -> Self {
        self.pq = policy;
        self
    }

    /// The field of a client certificate that gives its identity (default: the common
    /// name).
    #[must_use]
    pub fn client_identity(mut self, field: CertField) -> Self {
        self.field = field;
        self
    }

    /// Whether mutual TLS is enabled.
    pub fn has_client_ca(&self) -> bool {
        self.client_ca.is_some()
    }

    pub(crate) fn identity_field(&self) -> CertField {
        self.field
    }

    /// The `rustls` configuration. With tokens enabled too, a client certificate is
    /// requested, not required; one that is presented is verified during the handshake.
    pub(crate) fn server_config(
        &self,
        tokens: bool,
        web: bool,
    ) -> Result<Arc<ServerConfig>, ServerError> {
        let mut provider = aws_lc_rs::default_provider();
        // Set explicitly, so that the policy does not change with a dependency update.
        provider.kx_groups = match self.pq {
            PqPolicy::Require => vec![kx_group::X25519MLKEM768],
            _ => vec![kx_group::X25519MLKEM768, kx_group::X25519],
        };
        let provider = Arc::new(provider);
        let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| ServerError::config("TLS", e.to_string()))?;
        let builder = match &self.client_ca {
            Some(roots) => {
                let verifier =
                    WebPkiClientVerifier::builder_with_provider(Arc::new(roots.clone()), provider);
                let verifier = if tokens {
                    verifier.allow_unauthenticated()
                } else {
                    verifier
                };
                builder.with_client_cert_verifier(
                    verifier
                        .build()
                        .map_err(|e| ServerError::config("client CA", e.to_string()))?,
                )
            }
            None => builder.with_no_client_auth(),
        };
        let mut config = builder.with_cert_resolver(Arc::new(Resolver(Arc::clone(&self.source))));
        config.alpn_protocols = vec![b"h2".to_vec()];
        if web {
            config.alpn_protocols.push(b"http/1.1".to_vec());
        }
        Ok(Arc::new(config))
    }
}
