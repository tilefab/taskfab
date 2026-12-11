//! The connection to a remote engine, through `taskfab-client`.

use std::path::Path;

use taskfab_api::async_trait::async_trait;
use taskfab_client::{Client, PqPolicy};
use taskfab_console::Reconnect;

use crate::config::{Pq, Profile, expand};

/// A client built from a profile; it connects at its first call.
pub(crate) fn client(profile: &Profile, home: Option<&Path>) -> Result<Client, String> {
    let endpoint = profile
        .endpoint
        .as_deref()
        .ok_or("no engine to connect to: give --endpoint, or a profile with an endpoint")?;
    let mut builder = Client::builder(endpoint);
    if let Some(ca) = &profile.ca {
        builder = builder
            .ca_pem_file(expand(ca, home))
            .map_err(|e| e.to_string())?;
    }
    match (&profile.cert, &profile.key) {
        (Some(cert), Some(key)) => {
            builder = builder
                .client_cert_pem_files(expand(cert, home), expand(key, home))
                .map_err(|e| e.to_string())?;
        }
        (None, None) => {}
        _ => return Err("a client certificate needs both --cert and --key".to_owned()),
    }
    match (&profile.token_file, &profile.token_env) {
        (Some(file), None) => {
            builder = builder
                .token_file(expand(file, home))
                .map_err(|e| e.to_string())?;
        }
        (None, Some(name)) => {
            builder = builder.token_env(name).map_err(|e| e.to_string())?;
        }
        (None, None) => {}
        (Some(_), Some(_)) => {
            return Err("give a token file or a token variable, not both".to_owned());
        }
    }
    if let Some(pq) = profile.pq_key_exchange {
        builder = builder.pq_key_exchange(match pq {
            Pq::Prefer => PqPolicy::Prefer,
            Pq::Require => PqPolicy::Require,
        });
    }
    builder.build().map_err(|e| e.to_string())
}

/// The console's `reconnect` command: reads the token and certificate files again.
pub(crate) struct ClientReconnect(pub(crate) Client);

#[async_trait]
impl Reconnect for ClientReconnect {
    async fn reconnect(&self) -> Result<(), String> {
        self.0.reconnect().await.map_err(|e| e.to_string())
    }
}
