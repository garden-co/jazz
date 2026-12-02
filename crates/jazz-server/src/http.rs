//! The HTTP clients the server makes its requests with (blob stores, STS,
//! JWKS): webpki's roots, with ring.
//!
//! The server builds their TLS configuration itself and hands it to
//! reqwest. With reqwest's `rustls-no-provider` reqwest would take the
//! process's default crypto provider, and panic without one; a library must
//! not install that default for the program it is in.

use std::sync::{Arc, OnceLock};

/// A builder for a client that trusts webpki's roots. Every HTTP client of
/// the server starts here, and so do its tests'.
///
/// It carries its TLS configuration whole, so the builder's own TLS
/// settings (roots, versions, SNI) don't apply to it.
#[doc(hidden)]
pub fn http_client_builder() -> reqwest::ClientBuilder {
    static TLS: OnceLock<rustls::ClientConfig> = OnceLock::new();
    let tls = TLS.get_or_init(tls_config).clone();
    reqwest::Client::builder().tls_backend_preconfigured(tls)
}

/// The same TLS configuration, for clients other than reqwest's (the
/// forwarder's WebSockets, forward.rs).
pub(crate) fn tls_client_config() -> std::sync::Arc<rustls::ClientConfig> {
    static TLS: OnceLock<std::sync::Arc<rustls::ClientConfig>> = OnceLock::new();
    TLS.get_or_init(|| std::sync::Arc::new(tls_config()))
        .clone()
}

/// A client from [`http_client_builder`], otherwise as reqwest's default.
#[doc(hidden)]
pub fn http_client() -> reqwest::Client {
    http_client_builder()
        .build()
        .expect("a client with a preconfigured TLS backend builds")
}

/// HTTPS/1.1 with ring, trusting webpki's roots. As reqwest would configure
/// it, with HTTP/2 off.
fn tls_config() -> rustls::ClientConfig {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("ring supports the default protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config
}

#[cfg(test)]
mod tests {
    /// The server's clients bring their own crypto: they build with no
    /// default rustls provider, and install none for the program.
    #[test]
    fn a_client_needs_no_default_crypto_provider() {
        super::http_client();
        assert!(rustls::crypto::CryptoProvider::get_default().is_none());
    }
}
