//! Bearer tokens (TRANSPORT §6.1): `tfab_` and 43 base64url characters (256 random bits),
//! stored hashed with SHA-256 in `tokens.toml`, compared in constant time.
//!
//! The file lists one table per token:
//!
//! ```toml
//! [[tokens]]
//! name = "ci"
//! sha256 = "9f86d081…"                 # 64 hexadecimal digits
//! expires = "2027-06-30T00:00:00Z"     # optional
//! ```
//!
//! A token has a name (its identity, `token:<name>`) and no roles: roles come from the role
//! map only.

use std::fmt;
use std::path::{Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use taskfab_api::jiff::Timestamp;

use super::identity::MAX_IDENTITY_BYTES;
use crate::error::ServerError;

/// The prefix of every token.
pub const TOKEN_PREFIX: &str = "tfab_";

/// The base64url characters after the prefix: 32 random bytes.
const TOKEN_CHARS: usize = 43;

/// The tokens the server accepts.
#[derive(Clone, Default)]
pub struct TokenStore {
    tokens: Vec<StoredToken>,
    path: Option<PathBuf>,
}

#[derive(Clone)]
struct StoredToken {
    name: String,
    hash: [u8; 32],
    expires: Option<Timestamp>,
}

impl fmt::Debug for TokenStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Names only: the hashes stay out of logs.
        f.debug_struct("TokenStore")
            .field(
                "names",
                &self
                    .tokens
                    .iter()
                    .map(|t| t.name.as_str())
                    .collect::<Vec<_>>(),
            )
            .field("path", &self.path)
            .finish()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenFile {
    #[serde(default)]
    tokens: Vec<TokenLine>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenLine {
    name: String,
    sha256: String,
    #[serde(default)]
    expires: Option<Timestamp>,
}

/// What a token check found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenCheck {
    /// A known token, not expired: its name.
    Valid(String),
    /// A known token, expired.
    Expired(String),
    /// Not a token of the store (or not a token at all).
    Unknown,
}

impl TokenStore {
    /// Reads `tokens.toml`. On Unix, a file readable by group or others is refused.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, ServerError> {
        let path = path.as_ref();
        let text = crate::files::read_private(path)?;
        let mut store = Self::from_toml(&text).map_err(|reason| ServerError::Config {
            item: path.display().to_string(),
            reason,
        })?;
        store.path = Some(path.to_owned());
        Ok(store)
    }

    /// Reads the text of a token file.
    pub fn from_toml(text: &str) -> Result<Self, String> {
        let file: TokenFile = toml::from_str(text).map_err(|e| e.message().to_owned())?;
        let mut tokens: Vec<StoredToken> = Vec::with_capacity(file.tokens.len());
        for line in file.tokens {
            check_name(&line.name)?;
            if tokens.iter().any(|t| t.name == line.name) {
                return Err(format!("the token name {:?} is listed twice", line.name));
            }
            tokens.push(StoredToken {
                hash: parse_hash(&line.sha256).ok_or_else(|| {
                    format!("token {:?}: sha256 is not 64 hexadecimal digits", line.name)
                })?,
                name: line.name,
                expires: line.expires,
            });
        }
        Ok(Self { tokens, path: None })
    }

    /// The file this store was read from, if any.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Whether the store holds no token.
    pub fn is_empty(&self) -> bool {
        self.tokens.is_empty()
    }

    /// Checks a presented token at `now`. A text without the `tfab_` prefix, or of the
    /// wrong length, is refused before any hashing. Every stored hash is compared, in
    /// constant time, so the time taken does not tell which token came close.
    pub fn check(&self, token: &str, now: Timestamp) -> TokenCheck {
        let Some(rest) = token.strip_prefix(TOKEN_PREFIX) else {
            return TokenCheck::Unknown;
        };
        if rest.len() != TOKEN_CHARS {
            return TokenCheck::Unknown;
        }
        let hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let mut found = None;
        for stored in &self.tokens {
            if bool::from(stored.hash.ct_eq(&hash)) {
                found = Some(stored);
            }
        }
        match found {
            None => TokenCheck::Unknown,
            Some(t) if t.expires.is_some_and(|e| e <= now) => TokenCheck::Expired(t.name.clone()),
            Some(t) => TokenCheck::Valid(t.name.clone()),
        }
    }

    /// Whether the token named `name` is still valid at `now`: present and not expired.
    pub fn name_is_valid(&self, name: &str, now: Timestamp) -> bool {
        self.tokens
            .iter()
            .any(|t| t.name == name && t.expires.is_none_or(|e| e > now))
    }
}

/// A token made by [`generate_token`]: the token, shown once, and its line for
/// `tokens.toml`.
pub struct GeneratedToken {
    /// The token, to give to the client. It is not stored anywhere.
    pub token: String,
    /// The table to add to `tokens.toml`.
    pub line: String,
}

impl fmt::Debug for GeneratedToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GeneratedToken")
            .field("token", &"***")
            .field("line", &self.line)
            .finish()
    }
}

/// A new token named `name`, valid until `expires` if given.
pub fn generate_token(
    name: &str,
    expires: Option<Timestamp>,
) -> Result<GeneratedToken, ServerError> {
    check_name(name).map_err(|reason| ServerError::Config {
        item: format!("token name {name:?}"),
        reason,
    })?;
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| ServerError::Io {
        item: "the random source".to_owned(),
        reason: e.to_string(),
    })?;
    let token = format!("{TOKEN_PREFIX}{}", URL_SAFE_NO_PAD.encode(bytes));
    let hash = Sha256::digest(token.as_bytes());
    let hex: String = hash.iter().map(|b| format!("{b:02x}")).collect();
    let mut line = format!(
        "[[tokens]]\nname = {}\nsha256 = \"{hex}\"\n",
        toml_string(name)
    );
    if let Some(expires) = expires {
        line.push_str(&format!("expires = \"{expires}\"\n"));
    }
    Ok(GeneratedToken { token, line })
}

/// A token name: not empty, no control character, no `*` (a role pattern character), and
/// short enough that `token:<name>` is an identity (at most 256 bytes).
fn check_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("a token name is empty".to_owned());
    }
    if name.chars().any(|c| c.is_control() || c == '*') {
        return Err(format!(
            "the token name {name:?} holds a control character or `*`"
        ));
    }
    if "token:".len() + name.len() > MAX_IDENTITY_BYTES {
        return Err(format!(
            "the token name {name:?} makes an identity over {MAX_IDENTITY_BYTES} bytes"
        ));
    }
    Ok(())
}

fn parse_hash(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(text.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(out)
}

fn toml_string(text: &str) -> String {
    toml::Value::String(text.to_owned()).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now() -> Timestamp {
        "2026-12-11T00:00:00Z".parse().unwrap()
    }

    #[test]
    fn a_generated_token_matches_its_line() {
        let generated = generate_token("ci", None).unwrap();
        assert!(generated.token.starts_with(TOKEN_PREFIX));
        assert_eq!(generated.token.len(), TOKEN_PREFIX.len() + TOKEN_CHARS);
        let store = TokenStore::from_toml(&generated.line).unwrap();
        assert_eq!(
            store.check(&generated.token, now()),
            TokenCheck::Valid("ci".into())
        );
        assert!(!format!("{generated:?}").contains(&generated.token));
    }

    #[test]
    fn tokens_without_the_prefix_or_expired_are_refused() {
        let expires: Timestamp = "2026-01-01T00:00:00Z".parse().unwrap();
        let generated = generate_token("old", Some(expires)).unwrap();
        let store = TokenStore::from_toml(&generated.line).unwrap();
        assert_eq!(
            store.check(&generated.token, now()),
            TokenCheck::Expired("old".into())
        );
        let bare = generated.token.trim_start_matches(TOKEN_PREFIX);
        assert_eq!(store.check(bare, now()), TokenCheck::Unknown);
        assert_eq!(store.check("tfab_short", now()), TokenCheck::Unknown);
        assert!(!store.name_is_valid("old", now()));
    }

    #[test]
    fn bad_files_and_names_are_refused() {
        assert!(TokenStore::from_toml("[[tokens]]\nname = \"a\"\nsha256 = \"zz\"\n").is_err());
        assert!(
            TokenStore::from_toml("[[tokens]]\nname = \"a\"\nsha256 = \"00\"\nroles = []\n")
                .is_err()
        );
        let line = generate_token("twice", None).unwrap().line;
        assert!(TokenStore::from_toml(&format!("{line}{line}")).is_err());
        assert!(generate_token("", None).is_err());
        assert!(generate_token("ops-*", None).is_err());
        // `token:` and the name together: at most 256 bytes.
        assert!(generate_token(&"n".repeat(250), None).is_ok());
        assert!(generate_token(&"n".repeat(251), None).is_err());
    }
}
