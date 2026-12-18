//! tide-core — index, journal, chunking, identity, invite links, ignore rules.
//!
//! Clean-room implementation. See `docs/DESIGN.md` for the architecture.

pub mod chunker;
pub mod config;
pub mod conflict;
pub mod crypto;
pub mod db;
pub mod error;
pub mod identity;
pub mod ignore;
pub mod invite;
pub mod mask;
pub mod paths;
pub mod store;

pub use error::{Result, TideError};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Current unix time in milliseconds.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Current unix time in seconds.
pub fn now_secs() -> i64 {
    now_ms() / 1000
}
