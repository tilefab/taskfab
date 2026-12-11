//! Identities, prefixed by how they were established (TRANSPORT §6.1): `cert:<subject>`
//! (mutual TLS), `token:<name>` (bearer token), `uid:<n>` (Unix socket).

use std::fmt;

use x509_parser::extensions::GeneralName;
use x509_parser::prelude::{FromDer, X509Certificate};

/// The longest identity: an identity is the actor of the calls it makes.
pub const MAX_IDENTITY_BYTES: usize = taskfab_api::limits::ACTOR_BYTES;

/// Who makes a call, as the server established it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Identity {
    /// A client certificate: its chosen field with its marker, `CN=…`, `DNS=…` or `URI=…`.
    Cert(String),
    /// A bearer token: its name.
    Token(String),
    /// A Unix socket peer: its user id.
    Uid(u32),
}

impl fmt::Display for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cert(subject) => write!(f, "cert:{subject}"),
            Self::Token(name) => write!(f, "token:{name}"),
            Self::Uid(uid) => write!(f, "uid:{uid}"),
        }
    }
}

/// The field of a client certificate that gives its identity.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CertField {
    /// The subject's common name: `cert:CN=…`.
    #[default]
    CommonName,
    /// A DNS name of the subject alternative names: `cert:DNS=…`.
    DnsName,
    /// A URI of the subject alternative names: `cert:URI=…`.
    Uri,
}

/// Why a client certificate gives no identity.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CertIdentityError {
    /// The certificate could not be read.
    #[error("the client certificate cannot be read")]
    Unreadable,
    /// The chosen field holds no value, or several.
    #[error("the client certificate holds {0} values of the chosen field, not one")]
    NotOne(usize),
    /// The value is not valid UTF-8, or holds a control character.
    #[error("the chosen field of the client certificate is not clean text")]
    NotText,
    /// The identity would be over 256 bytes.
    #[error("the identity of the client certificate is over {MAX_IDENTITY_BYTES} bytes")]
    TooLong,
}

/// The identity of the client certificate `der`: the chosen field, which must hold exactly
/// one value of clean text (no case folding, no escaping), at most 256 bytes with its
/// prefix. Never cut: a cut could make two identities collide.
pub fn cert_identity(der: &[u8], field: CertField) -> Result<Identity, CertIdentityError> {
    let (_, cert) = X509Certificate::from_der(der).map_err(|_| CertIdentityError::Unreadable)?;
    let (marker, values): (&str, Vec<Option<String>>) = match field {
        CertField::CommonName => (
            "CN",
            cert.subject()
                .iter_common_name()
                .map(|cn| cn.as_str().ok().map(str::to_owned))
                .collect(),
        ),
        CertField::DnsName | CertField::Uri => {
            let names = cert
                .subject_alternative_name()
                .map_err(|_| CertIdentityError::Unreadable)?
                .map(|ext| ext.value.general_names.clone())
                .unwrap_or_default();
            let values = names
                .iter()
                .filter_map(|name| match (field, name) {
                    (CertField::DnsName, GeneralName::DNSName(v))
                    | (CertField::Uri, GeneralName::URI(v)) => Some(Some((*v).to_owned())),
                    _ => None,
                })
                .collect();
            (
                if field == CertField::Uri {
                    "URI"
                } else {
                    "DNS"
                },
                values,
            )
        }
    };
    let [value] = values.as_slice() else {
        return Err(CertIdentityError::NotOne(values.len()));
    };
    let value = value.as_deref().ok_or(CertIdentityError::NotText)?;
    if value.is_empty() || value.chars().any(char::is_control) {
        return Err(CertIdentityError::NotText);
    }
    let identity = Identity::Cert(format!("{marker}={value}"));
    if identity.to_string().len() > MAX_IDENTITY_BYTES {
        return Err(CertIdentityError::TooLong);
    }
    Ok(identity)
}

#[cfg(test)]
mod tests {
    use rcgen::{CertificateParams, DnType, KeyPair, SanType};

    use super::*;

    fn cert(cn: &[&str], dns: &[&str], uris: &[&str]) -> Vec<u8> {
        let mut params = CertificateParams::default();
        params.distinguished_name = rcgen::DistinguishedName::new();
        for name in cn {
            params.distinguished_name.push(DnType::CommonName, *name);
        }
        for name in dns {
            params
                .subject_alt_names
                .push(SanType::DnsName((*name).try_into().unwrap()));
        }
        for uri in uris {
            params
                .subject_alt_names
                .push(SanType::URI((*uri).try_into().unwrap()));
        }
        let key = KeyPair::generate().unwrap();
        params.self_signed(&key).unwrap().der().to_vec()
    }

    #[test]
    fn each_field_gives_its_marker() {
        let der = cert(&["ops-1"], &["ops.example"], &["spiffe://example/ops"]);
        let id = |f| cert_identity(&der, f).unwrap().to_string();
        assert_eq!(id(CertField::CommonName), "cert:CN=ops-1");
        assert_eq!(id(CertField::DnsName), "cert:DNS=ops.example");
        assert_eq!(id(CertField::Uri), "cert:URI=spiffe://example/ops");
    }

    #[test]
    fn a_field_with_no_value_or_two_is_refused() {
        let two = cert(&["a"], &["a.example", "b.example"], &[]);
        assert_eq!(
            cert_identity(&two, CertField::DnsName),
            Err(CertIdentityError::NotOne(2))
        );
        assert_eq!(
            cert_identity(&two, CertField::Uri),
            Err(CertIdentityError::NotOne(0))
        );
        let none = cert(&[], &["a.example"], &[]);
        assert_eq!(
            cert_identity(&none, CertField::CommonName),
            Err(CertIdentityError::NotOne(0))
        );
    }

    #[test]
    fn a_long_identity_is_refused_never_cut() {
        let long = "x".repeat(MAX_IDENTITY_BYTES);
        let der = cert(&[&long], &[], &[]);
        assert_eq!(
            cert_identity(&der, CertField::CommonName),
            Err(CertIdentityError::TooLong)
        );
        assert_eq!(
            cert_identity(b"not a certificate", CertField::CommonName),
            Err(CertIdentityError::Unreadable)
        );
    }

    #[test]
    fn identities_are_prefixed() {
        assert_eq!(Identity::Token("ci".into()).to_string(), "token:ci");
        assert_eq!(Identity::Uid(1000).to_string(), "uid:1000");
    }
}
