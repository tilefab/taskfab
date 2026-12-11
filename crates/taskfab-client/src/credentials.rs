//! What the client presents: a bearer token from a file or a variable, and its TLS
//! configuration (CLIENT §2.1, TRANSPORT §5).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::crypto::aws_lc_rs::{self, kx_group};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore};
use taskfab_protocol::PqPolicy;

use crate::error::ClientError;

/// Where the token comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TokenSource {
    /// No token: a client certificate, the Unix socket, or nothing.
    None,
    /// A file, read again on `reconnect` and when the server refuses the token.
    File(PathBuf),
    /// A variable of the environment, read once: it cannot change.
    Env(String),
}

impl TokenSource {
    /// Reads the token.
    pub(crate) fn read(&self) -> Result<Option<String>, ClientError> {
        match self {
            Self::None => Ok(None),
            Self::File(path) => read_token_file(path).map(Some),
            Self::Env(name) => read_token_env(name).map(Some),
        }
    }

    /// Whether the token can change during the life of the process.
    pub(crate) fn can_rotate(&self) -> bool {
        matches!(self, Self::File(_))
    }
}

fn read_token_file(path: &Path) -> Result<String, ClientError> {
    let error = |reason: String| ClientError::TokenFile {
        path: path.to_owned(),
        reason,
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(path)
            .map_err(|e| error(e.to_string()))?
            .permissions()
            .mode();
        if mode & 0o077 != 0 {
            return Err(error(format!(
                "it is readable by group or others (mode {:o}); make it 0600",
                mode & 0o777
            )));
        }
    }
    let text = std::fs::read_to_string(path).map_err(|e| error(e.to_string()))?;
    check_token(&text).map_err(|reason| error(reason.to_owned()))
}

fn read_token_env(name: &str) -> Result<String, ClientError> {
    let error = |reason: &str| ClientError::TokenEnv {
        name: name.to_owned(),
        reason: reason.to_owned(),
    };
    let value = std::env::var(name).map_err(|e| match e {
        std::env::VarError::NotPresent => error("it is not set"),
        std::env::VarError::NotUnicode(_) => error("it is not text"),
    })?;
    check_token(&value).map_err(error)
}

/// The token of a file or variable: trimmed, not empty, printable ASCII.
fn check_token(text: &str) -> Result<String, &'static str> {
    let token = text.trim();
    if token.is_empty() {
        return Err("it holds no token");
    }
    if !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err("the token holds characters other than printable ASCII");
    }
    Ok(token.to_owned())
}

/// PEM text, from a file or given in code.
#[derive(Debug, Clone)]
pub(crate) enum Pem {
    File(PathBuf),
    Text(Vec<u8>),
}

impl Pem {
    fn read(&self) -> Result<(Vec<u8>, PathBuf), ClientError> {
        match self {
            Self::File(path) => std::fs::read(path)
                .map(|bytes| (bytes, path.clone()))
                .map_err(|e| ClientError::Certificate {
                    path: path.clone(),
                    reason: e.to_string(),
                }),
            Self::Text(bytes) => Ok((bytes.clone(), PathBuf::from("<pem>"))),
        }
    }
}

/// The TLS settings, read again by `reconnect`.
#[derive(Debug, Clone, Default)]
pub(crate) struct TlsSettings {
    /// The CAs the server's certificate must chain to; absent: the system's roots.
    pub(crate) ca: Option<Pem>,
    /// The client certificate chain and its key, for mutual TLS.
    pub(crate) client: Option<(Pem, Pem)>,
    pub(crate) pq: PqPolicy,
}

impl TlsSettings {
    /// The `rustls` configuration: TLS 1.3 only, the key exchange groups of the policy,
    /// ALPN `h2` only.
    pub(crate) fn config(&self) -> Result<Arc<ClientConfig>, ClientError> {
        let mut provider = aws_lc_rs::default_provider();
        provider.kx_groups = match self.pq {
            PqPolicy::Require => vec![kx_group::X25519MLKEM768],
            _ => vec![kx_group::X25519MLKEM768, kx_group::X25519],
        };
        let roots = self.roots()?;
        let builder = ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| ClientError::Certificate {
                path: PathBuf::from("<tls>"),
                reason: e.to_string(),
            })?
            .with_root_certificates(roots);
        let mut config = match &self.client {
            Some((cert, key)) => {
                let (cert_pem, cert_path) = cert.read()?;
                let (key_pem, key_path) = key.read()?;
                let chain = CertificateDer::pem_slice_iter(&cert_pem)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| ClientError::Certificate {
                        path: cert_path.clone(),
                        reason: e.to_string(),
                    })?;
                if chain.is_empty() {
                    return Err(ClientError::Certificate {
                        path: cert_path,
                        reason: "no certificate in the PEM text".to_owned(),
                    });
                }
                let key = PrivateKeyDer::from_pem_slice(&key_pem).map_err(|e| {
                    ClientError::Certificate {
                        path: key_path.clone(),
                        reason: e.to_string(),
                    }
                })?;
                builder
                    .with_client_auth_cert(chain, key)
                    .map_err(|e| ClientError::Certificate {
                        path: key_path,
                        reason: e.to_string(),
                    })?
            }
            None => builder.with_no_client_auth(),
        };
        config.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Arc::new(config))
    }

    fn roots(&self) -> Result<RootCertStore, ClientError> {
        let mut roots = RootCertStore::empty();
        match &self.ca {
            Some(ca) => {
                let (pem, path) = ca.read()?;
                for cert in CertificateDer::pem_slice_iter(&pem) {
                    let cert = cert.map_err(|e| ClientError::Certificate {
                        path: path.clone(),
                        reason: e.to_string(),
                    })?;
                    roots.add(cert).map_err(|e| ClientError::Certificate {
                        path: path.clone(),
                        reason: e.to_string(),
                    })?;
                }
                if roots.is_empty() {
                    return Err(ClientError::Certificate {
                        path,
                        reason: "no certificate in the PEM text".to_owned(),
                    });
                }
            }
            None => {
                let found = rustls_native_certs::load_native_certs();
                for error in &found.errors {
                    tracing::debug!(target: "taskfab_client", %error, "a system root certificate cannot be read");
                }
                let (added, _) = roots.add_parsable_certificates(found.certs);
                if added == 0 {
                    return Err(ClientError::Certificate {
                        path: PathBuf::from("<system roots>"),
                        reason:
                            "no root certificate found on this system; give a CA with `ca_pem_file`"
                                .to_owned(),
                    });
                }
            }
        }
        Ok(roots)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic, reason = "tests")]

    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "tfab-client-{name}-{}-{}",
            std::process::id(),
            fastrand::u64(..)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_token_file_is_trimmed_and_checked() {
        let dir = scratch("token");
        let path = dir.join("token");
        std::fs::write(&path, "tfab_abc\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
            let Err(ClientError::TokenFile { reason, .. }) = read_token_file(&path) else {
                panic!("a group-readable token file was read");
            };
            assert!(reason.contains("640"), "{reason}");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert_eq!(read_token_file(&path).unwrap(), "tfab_abc");
        std::fs::write(&path, "  \n").unwrap();
        assert!(read_token_file(&path).is_err());
        std::fs::write(&path, "tfab a").unwrap();
        assert!(read_token_file(&path).is_err());
        assert!(read_token_file(&dir.join("missing")).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_unset_variable_is_an_error() {
        let Err(ClientError::TokenEnv { name, .. }) =
            read_token_env("TASKFAB_TEST_SURELY_UNSET_VARIABLE")
        else {
            panic!("an unset variable gave a token");
        };
        assert_eq!(name, "TASKFAB_TEST_SURELY_UNSET_VARIABLE");
    }
}
