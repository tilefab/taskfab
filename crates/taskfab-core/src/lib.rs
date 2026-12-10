//! The taskfab engine: scheduler, executor, store and event bus.

#![deny(unsafe_code)]

// Unsafe code is allowed only in the Windows modules that call `windows-sys`.

// The lock of a persistent store; `SqliteStore` will use it, and it is tested now on every
// platform.
#[cfg_attr(not(test), allow(dead_code))]
mod lock_file;
