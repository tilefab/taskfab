//! An engine, a server in front of it that can be restarted, and clients of it over the
//! in-memory transport.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers, each test file uses a part of them"
)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use taskfab::async_trait::async_trait;
use taskfab::client::{Client, ClientBuilder};
use taskfab::server::{
    Role, RoleMap, Server, ServerHandle, ServerLimits, TokenStore, generate_token,
};
use taskfab::{Engine, EngineApi, Output, RunContext, TaskError, TaskHandler, TaskSpec};

/// A new directory under the system's temporary directory.
pub fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tfab-{name}-{}-{}",
        std::process::id(),
        taskfab::RunId::generate()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Writes `text` to `path` with mode `0600`.
pub fn write_private(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

/// A task that sleeps `{"ms": n}` milliseconds.
struct Sleep;

#[async_trait]
impl TaskHandler for Sleep {
    async fn run(&self, _ctx: RunContext, params: Value) -> Result<Output, TaskError> {
        let ms = params["ms"].as_u64().unwrap_or(0);
        tokio::time::sleep(Duration::from_millis(ms)).await;
        Ok(Output::new())
    }
}

/// A started engine with the task `sleep`.
pub async fn engine() -> Engine {
    let engine = Engine::builder()
        .task(TaskSpec::new("sleep", Sleep).params_schema_json(json!({
            "type": "object",
            "properties": { "ms": { "type": "integer", "minimum": 0 } },
        })))
        .build()
        .unwrap();
    engine.start().await.unwrap();
    engine
}

/// A server in front of `api`, with one token per role in files, that can be restarted.
pub struct Stack {
    api: Arc<dyn EngineApi>,
    limits: ServerLimits,
    pub dir: PathBuf,
    /// The `tokens.toml` table of each role.
    lines: Mutex<BTreeMap<&'static str, String>>,
    slot: Arc<tokio::sync::Mutex<Option<ServerHandle>>>,
}

const ROLES: [Role; 3] = [Role::Observer, Role::Operator, Role::Admin];

impl Stack {
    pub async fn start(api: Arc<dyn EngineApi>, limits: ServerLimits) -> Self {
        let dir = scratch("stack");
        let mut lines = BTreeMap::new();
        let mut roles = String::new();
        for role in ROLES {
            let name = role.as_str();
            let generated = generate_token(name, None).unwrap();
            lines.insert(name, generated.line);
            write_private(&dir.join(name), &generated.token);
            roles.push_str(&format!(
                "[[roles]]\nidentity = \"token:{name}\"\nroles = [\"{name}\"]\n"
            ));
        }
        write_private(&dir.join("roles.toml"), &roles);
        let stack = Self {
            api,
            limits,
            dir,
            lines: Mutex::new(lines),
            slot: Arc::new(tokio::sync::Mutex::new(None)),
        };
        stack.write_tokens();
        let server = stack.server().await;
        *stack.slot.lock().await = Some(server);
        stack
    }

    fn write_tokens(&self) {
        let text: String = self.lines.lock().unwrap().values().cloned().collect();
        write_private(&self.dir.join("tokens.toml"), &text);
    }

    async fn server(&self) -> ServerHandle {
        Server::builder(Arc::clone(&self.api))
            .listen_in_memory()
            .tokens(TokenStore::from_file(self.dir.join("tokens.toml")).unwrap())
            .roles(RoleMap::from_file(self.dir.join("roles.toml")).unwrap())
            .limits(self.limits.clone())
            .build()
            .unwrap()
            .start()
            .await
            .unwrap()
    }

    /// Stops the server: the calls still running after `grace` are cut.
    pub async fn stop(&self, grace: Duration) {
        let old = self.slot.lock().await.take();
        if let Some(old) = old {
            old.shutdown(grace).await;
        }
    }

    /// Starts the server again.
    pub async fn resume(&self) {
        let server = self.server().await;
        *self.slot.lock().await = Some(server);
    }

    /// Stops the server and starts it again.
    pub async fn restart(&self, grace: Duration) {
        self.stop(grace).await;
        self.resume().await;
    }

    /// Gives `role` a new token on the server (reloaded), and returns it; the client's
    /// file is not changed.
    pub async fn rotate(&self, role: Role) -> String {
        let generated = generate_token(role.as_str(), None).unwrap();
        self.lines
            .lock()
            .unwrap()
            .insert(role.as_str(), generated.line);
        self.write_tokens();
        self.slot
            .lock()
            .await
            .as_ref()
            .unwrap()
            .reload_auth()
            .unwrap();
        generated.token
    }

    /// The token file of `role`, as the clients read it.
    pub fn token_file(&self, role: Role) -> PathBuf {
        self.dir.join(role.as_str())
    }

    /// A client builder over the in-memory transport, without credentials.
    pub fn builder(&self) -> ClientBuilder {
        let slot = Arc::clone(&self.slot);
        Client::in_process(move || {
            let slot = Arc::clone(&slot);
            async move {
                match slot.lock().await.as_ref() {
                    Some(server) => server
                        .connect_in_memory()
                        .await
                        .map_err(std::io::Error::other),
                    None => Err(std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "the test server is stopped",
                    )),
                }
            }
        })
    }

    /// A client with the token file of `role`.
    pub fn client(&self, role: Role) -> Client {
        self.builder()
            .token_file(self.token_file(role))
            .unwrap()
            .build()
            .unwrap()
    }
}

impl Drop for Stack {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
