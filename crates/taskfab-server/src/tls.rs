//! TLS (TRANSPORT §5): TLS 1.3 only, through `rustls` with the `aws-lc-rs` provider; the
//! hybrid post-quantum group X25519MLKEM768 first; mutual TLS when a client CA is given;
//! ALPN `h2`, and `http/1.1` when gRPC-Web is served.

use std::path::Path;
use std::sync::Arc;

use rustls::crypto::aws_lc_rs::{self, kx_group};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
pub use taskfab_protocol::PqPolicy;

use crate::auth::CertField;
use crate::error::ServerError;

/// The TLS configuration of the TCP listeners.
#[derive(Debug)]
pub struct TlsConfig {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    client_ca: Option<RootCertStore>,
    pq: PqPolicy,
    field: CertField,
}

impl TlsConfig {
    /// The server's certificate chain and private key, from PEM files.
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

    /// The server's certificate chain and private key, as PEM text.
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
        let config = Self {
            chain,
            key,
            client_ca: None,
            pq: PqPolicy::default(),
            field: CertField::default(),
        };
        // Checks now that the key matches the certificate.
        config.server_config(false, false)?;
        Ok(config)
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
        let mut config = builder
            .with_single_cert(self.chain.clone(), self.key.clone_key())
            .map_err(|e| ServerError::config("server certificate", e.to_string()))?;
        config.alpn_protocols = vec![b"h2".to_vec()];
        if web {
            config.alpn_protocols.push(b"http/1.1".to_vec());
        }
        Ok(Arc::new(config))
    }
}
