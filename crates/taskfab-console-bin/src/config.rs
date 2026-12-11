//! The configuration file and its profiles (CLIENT §3.8).

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};

use directories::{BaseDirs, ProjectDirs};
use serde::Deserialize;

/// `config.toml`: the profiles, and the one used without `--profile`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    pub(crate) default: Option<String>,
    #[serde(default)]
    pub(crate) profiles: BTreeMap<String, Profile>,
}

/// How to reach one engine. Every field can be given on the command line too, which wins.
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Profile {
    pub(crate) endpoint: Option<String>,
    pub(crate) ca: Option<String>,
    pub(crate) cert: Option<String>,
    pub(crate) key: Option<String>,
    pub(crate) token_file: Option<String>,
    pub(crate) token_env: Option<String>,
    pub(crate) pq_key_exchange: Option<Pq>,
}

/// `pq_key_exchange`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Pq {
    /// The hybrid post-quantum group first, then a classical one.
    Prefer,
    /// The hybrid post-quantum group only.
    Require,
}

impl Profile {
    /// This profile, with each field of `over` that is set in its place.
    pub(crate) fn overridden_by(self, over: Self) -> Self {
        Self {
            endpoint: over.endpoint.or(self.endpoint),
            ca: over.ca.or(self.ca),
            cert: over.cert.or(self.cert),
            key: over.key.or(self.key),
            token_file: over.token_file.or(self.token_file),
            token_env: over.token_env.or(self.token_env),
            pq_key_exchange: over.pq_key_exchange.or(self.pq_key_exchange),
        }
    }
}

/// The directories of the console: `~/.config/taskfab-console` on Linux, and the platform's
/// equivalents elsewhere.
pub(crate) fn dirs() -> Option<ProjectDirs> {
    ProjectDirs::from("", "", "taskfab-console")
}

/// The user's home directory.
pub(crate) fn home() -> Option<PathBuf> {
    BaseDirs::new().map(|d| d.home_dir().to_path_buf())
}

/// A path as written in the configuration or on the command line: a leading `~/` is the
/// home directory, on every platform; nothing else is expanded (no `$VAR`).
pub(crate) fn expand(path: &str, home: Option<&Path>) -> PathBuf {
    match (path.strip_prefix("~/"), home) {
        (Some(rest), Some(home)) => home.join(rest),
        _ => PathBuf::from(path),
    }
}

/// Why the configuration cannot be used.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ConfigError {
    #[error("the configuration file {} cannot be read: {source}", path.display())]
    Read { path: PathBuf, source: io::Error },
    #[error("the configuration file {} is invalid: {source}", path.display())]
    Invalid {
        path: PathBuf,
        source: toml::de::Error,
    },
    #[error("no profile named {0:?} in the configuration")]
    UnknownProfile(String),
}

/// Reads the configuration: `path` if given (it must exist), else the default file if it
/// exists.
pub(crate) fn load(path: Option<&Path>) -> Result<Config, ConfigError> {
    let (path, required) = match path {
        Some(p) => (p.to_path_buf(), true),
        None => match dirs() {
            Some(d) => (d.config_dir().join("config.toml"), false),
            None => return Ok(Config::default()),
        },
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if !required && e.kind() == io::ErrorKind::NotFound => {
            return Ok(Config::default());
        }
        Err(source) => return Err(ConfigError::Read { path, source }),
    };
    toml::from_str(&text).map_err(|source| ConfigError::Invalid { path, source })
}

impl Config {
    /// The profile `name`, or else the default one; its name too, for the history file.
    pub(crate) fn profile(
        &self,
        name: Option<&str>,
    ) -> Result<(Option<String>, Profile), ConfigError> {
        let Some(name) = name.or(self.default.as_deref()) else {
            return Ok((None, Profile::default()));
        };
        match self.profiles.get(name) {
            Some(p) => Ok((Some(name.to_owned()), p.clone())),
            None => Err(ConfigError::UnknownProfile(name.to_owned())),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "tests")]

    use super::*;

    #[test]
    fn a_leading_tilde_is_the_home_directory_and_nothing_else_is_expanded() {
        let home = Path::new("/home/me");
        assert_eq!(
            expand("~/.config/prod.token", Some(home)),
            home.join(".config/prod.token")
        );
        for kept in [
            "$HOME/prod.token",
            "${HOME}/prod.token",
            "%USERPROFILE%/prod.token",
            "~other/prod.token",
            "~",
            "a/~/b",
            "/etc/prod.token",
        ] {
            assert_eq!(expand(kept, Some(home)), PathBuf::from(kept), "{kept}");
        }
        // Without a home directory, the path is kept as written.
        assert_eq!(expand("~/x", None), PathBuf::from("~/x"));
    }

    #[test]
    fn profiles_and_their_overrides() {
        let config: Config = toml::from_str(
            r#"
            default = "prod"

            [profiles.prod]
            endpoint = "https://engine.example:7443"
            ca = "~/.config/taskfab-console/prod-ca.crt"
            token_file = "~/.config/taskfab-console/prod.token"
            pq_key_exchange = "require"

            [profiles.dev]
            endpoint = "http://127.0.0.1:7443"
            token_env = "TASKFAB_TOKEN"
            "#,
        )
        .unwrap();
        let (name, prod) = config.profile(None).unwrap();
        assert_eq!(name.as_deref(), Some("prod"));
        assert_eq!(prod.pq_key_exchange, Some(Pq::Require));
        let (_, dev) = config.profile(Some("dev")).unwrap();
        assert_eq!(dev.token_env.as_deref(), Some("TASKFAB_TOKEN"));
        assert!(matches!(
            config.profile(Some("staging")),
            Err(ConfigError::UnknownProfile(_))
        ));
        // The command line wins, field by field.
        let merged = prod.overridden_by(Profile {
            endpoint: Some("https://other:7443".to_owned()),
            ..Profile::default()
        });
        assert_eq!(merged.endpoint.as_deref(), Some("https://other:7443"));
        assert_eq!(
            merged.token_file.as_deref(),
            Some("~/.config/taskfab-console/prod.token")
        );
        // An unknown key is refused, not ignored.
        assert!(toml::from_str::<Config>("[profiles.x]\ntoken = \"secret\"\n").is_err());
        // No configuration and no profile: nothing set.
        assert_eq!(
            Config::default().profile(None).unwrap(),
            (None, Profile::default())
        );
    }
}
