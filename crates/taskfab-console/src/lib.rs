//! A terminal console over any `EngineApi`, in process or remote. It has no network
//! dependency: the binary `taskfab-console` brings the client.
//!
//! ```no_run
//! # async fn example(engine: taskfab_core::Engine) -> Result<(), Box<dyn std::error::Error>> {
//! use taskfab_console::{Console, ConsoleOptions};
//!
//! // Inside the application, after `engine.start().await?`:
//! if let Some(console) = Console::open(engine.api(), ConsoleOptions::default())? {
//!     // Ends on `quit`, Ctrl+D, or the engine stopping.
//!     tokio::spawn(console.run());
//! }
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]

mod args;
mod command;
mod complete;
mod console;
mod display;
mod oneshot;
mod ops;
mod params;
mod plain;

pub use console::{Console, ConsoleError, ConsoleOptions, Reconnect};
pub use oneshot::{CommandOptions, CommandOutput};
pub use plain::{PlainError, PlainFormat, PlainOptions};
pub use taskfab_mirror::{ConnectionError, ConnectionErrorKind, ConnectionState};
