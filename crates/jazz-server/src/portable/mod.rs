//! Code every host of a Jazz core runs, whatever carries its sockets and
//! store: the native server (`crate::server`) and a Cloudflare Durable
//! Object (jazz-wasm). Nothing here depends on threads, a tokio runtime,
//! the network, the file system or the clock, so it compiles for wasm32.
//! Each host keeps its own I/O around it.

pub mod accounts;
pub mod admission;
pub mod backend_signing_key;
pub mod catalogue;
pub mod deployment;
pub mod device_account_keys;
pub mod encryption_key_counts;
pub mod encryption_settings;
pub mod guest;
pub mod handshake;
pub mod history;
pub mod session;
pub mod websocket_codec;

#[cfg(test)]
mod core_deploy_tests;
