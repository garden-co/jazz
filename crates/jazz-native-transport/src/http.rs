//! The HTTP clients native Jazz clients make their requests with, and the
//! roots those trust: the OS's beside webpki's, as the WebSocket does.
//!
//! Jazz builds their TLS configuration itself and hands it to reqwest, so
//! nothing about it depends on how the rest of the program set up reqwest
//! or rustls:
//!
//! - The roots are the OS store's that parse, beside webpki's. Not reqwest's
//!   own OS roots (its platform verifier): what it does with a store where
//!   nothing parses is its own, and on Android it needs JNI set up first.
//!   Building a client never fails on a bad, empty or missing store.
//! - The crypto is ring's, named here. With reqwest's `rustls-no-provider`
//!   reqwest would take the process default provider, and panic without
//!   one; a library must not install that default for the app it is in.

use std::sync::{Arc, OnceLock};

use rustls::RootCertStore;

/// A builder for a client that trusts the OS's roots and webpki's. Every
/// HTTP client of the native client crates starts here.
///
/// It carries its TLS configuration whole, so the builder's own TLS
/// settings (roots, versions, SNI) don't apply to it.
///
/// The OS store is read once per process, as reading it can be slow; only
/// the configuration is shared, as a client's pool belongs to the runtime
/// it is used on.
#[doc(hidden)]
pub fn http_client_builder() -> reqwest::ClientBuilder {
    static TLS: OnceLock<rustls::ClientConfig> = OnceLock::new();
    let tls = TLS.get_or_init(|| tls_config(roots())).clone();
    reqwest::Client::builder().tls_backend_preconfigured(tls)
}

/// HTTPS/1.1 with ring, trusting `roots`. As reqwest would configure it,
/// with HTTP/2 off.
fn tls_config(roots: RootCertStore) -> rustls::ClientConfig {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("ring supports the default protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config
}

/// webpki's roots, and the OS store's that parse. None from the OS is no
/// error: there is no store to read on Android, iOS or a distroless image,
/// and webpki's roots remain.
fn roots() -> RootCertStore {
    let mut roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let loaded = rustls_native_certs::load_native_certs();
    let found = loaded.certs.len();
    // One root that doesn't parse would fail a client built with all of
    // them, and OS stores often hold a few.
    let (usable, _) = roots.add_parsable_certificates(loaded.certs);
    if !loaded.errors.is_empty() || (found > 0 && usable == 0) {
        tracing::warn!(
            found,
            usable,
            errors = ?loaded.errors,
            "cannot use all of the OS certificate store: HTTPS requests trust the webpki roots and what could be read"
        );
    }
    roots
}
