//! Native HTTP/WebSocket server adapter for Jazz's semantic runtime.
//!
//! Without the default `native` feature only the host-independent engine
//! side builds (`runtime`'s engine and `portable`): what a Cloudflare
//! Durable Object host (jazz-wasm) runs on wasm32.

#[cfg(feature = "native")]
pub mod forward;
#[cfg(feature = "native")]
mod http;
#[cfg(feature = "native")]
#[doc(hidden)]
pub use http::{http_client, http_client_builder};
#[cfg(feature = "native")]
mod kv;
#[cfg(feature = "native")]
pub mod memory_warning;
#[cfg(feature = "native")]
pub mod middleware;
// Shared with the Durable Object host (jazz-wasm); not a stable API.
#[cfg(all(test, feature = "native"))]
mod blob_fixtures;
#[cfg(feature = "native")]
mod free_memory;
#[doc(hidden)]
pub mod portable;
#[cfg(feature = "native")]
pub mod profiling;
#[cfg(feature = "native")]
pub mod resources;
pub mod runtime;
#[cfg(feature = "native")]
pub mod s3;
#[doc(hidden)]
pub mod s3_signing;
#[cfg(feature = "native")]
pub mod server;
#[cfg(feature = "native")]
pub mod storage_cache;
#[cfg(feature = "native")]
pub mod store_warmup;
#[cfg(feature = "native")]
mod tcp;
#[cfg(feature = "native")]
pub mod vercel_blob;

#[cfg(feature = "native")]
mod native;
#[cfg(feature = "native")]
pub use native::*;
