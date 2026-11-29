//! Native transport adapter boundary.
//!
//! A socket implementation belongs to a target shell, not to the semantic
//! crate. This contract uses the core's already-buffered
//! [`WireTransport`](crate::wire::WireTransport): an adapter owns DNS, TLS,
//! WebSocket framing and its async pump, while `jazz` owns wire negotiation
//! and peer state. Do not add an adapter dependency back to `jazz` merely to
//! construct a client connection.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::app_id::AppId;
use crate::ids::AuthorSubject;
use crate::tools::websocket_prelude_auth::AuthConfig;
use crate::wire::WireTransport;

/// Requested native peer-link admission. Scope-isolated relay admission requires
/// explicit support from the authenticated upstream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeTransportLink {
    #[default]
    OrdinarySession,
    ScopeIsolatedClientRelay,
}

/// Inputs supplied by a client or its local persistence relay when opening a native
/// peer link. The wake callback is only for newly staged inbound work: waking
/// for outbound sends creates an empty-tick feedback loop in the synchronous
/// database owner.
#[derive(Clone)]
pub struct NativeTransportRequest {
    pub requested_link: NativeTransportLink,
    pub server_url: String,
    pub app_id: AppId,
    pub peer_identity: AuthorSubject,
    pub auth: AuthConfig,
    /// The `Authorization` header of the socket's upgrade request: what an
    /// app's own backend authenticates its native clients by (its bearer),
    /// as a browser's request carries the app's cookie. Never sent to a core.
    pub authorization: Option<String>,
    /// The published permissions bundle a stated session is pinned to
    /// (see `AppContext::bundle`, with the `runtime` feature).
    pub bundle: Option<String>,
    pub wake: Arc<dyn Fn() + Send + Sync>,
}

impl std::fmt::Debug for NativeTransportRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeTransportRequest")
            .field("requested_link", &self.requested_link)
            .field("server_url", &self.server_url)
            .field("app_id", &self.app_id)
            .field("peer_identity", &self.peer_identity)
            // Authentication can contain JWTs, backend/admin credentials, and
            // an impersonated session. Requests are routinely included in
            // connection diagnostics, so no auth detail is safe to expose.
            .field("auth", &"<redacted>")
            .field(
                "authorization",
                &self.authorization.as_ref().map(|_| "<redacted>"),
            )
            .field("wake", &"inbound-only callback")
            .finish()
    }
}

/// A negotiated byte transport returned by a target-specific connector.
///
/// The server authenticates the link during the adapter handshake, so no
/// identity travels in semantic messages. `terminal` observes the adapter's
/// actual socket pump rather than semantic queue activity.
pub struct ConnectedNativeTransport {
    pub transport: Box<dyn WireTransport + Send>,
    pub protocol_version: u16,
    pub features: u64,
    /// Resolves exactly once when the established adapter pump stops.
    pub terminal: NativeTransportTerminalFuture,
}

/// Future returned by a target-specific native connector.
pub type NativeTransportFuture = Pin<
    Box<
        dyn Future<Output = Result<ConnectedNativeTransport, NativeTransportError>>
            + Send
            + 'static,
    >,
>;

/// Future that resolves exactly once when an established adapter pump stops.
pub type NativeTransportTerminalFuture =
    Pin<Box<dyn Future<Output = NativeTransportTerminal> + Send + 'static>>;

/// Terminal outcome of an established native transport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeTransportTerminal {
    /// The transport owner dropped its established connection deliberately.
    OwnerDropped,
    /// The remote peer closed the established connection.
    PeerClosed(String),
    /// The adapter stopped because transport input was invalid or I/O failed.
    Failed(NativeTransportError),
}

/// Error at the target/socket boundary, before a core peer has been attached.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum NativeTransportError {
    /// The peer is unavailable; local work may continue while connection retries.
    #[error("{0}")]
    Retryable(String),
    /// Admission, protocol, or an unclassified adapter failure must fail closed.
    #[error("{0}")]
    Terminal(String),
    /// The upstream refused the request's credential. Retrying with the same
    /// credential cannot succeed; a refreshed one can. Fails closed like
    /// [`Self::Terminal`] until the caller supplies a new credential.
    #[error("{0}")]
    AuthRejected(String),
    /// The server answered the attempt with a wire error before its hello.
    /// The shared link classifies it ([`crate::link::LinkFailure::from_wire_error`]),
    /// so every host treats a server's answer the same way.
    #[error("websocket rejected: {0:?}")]
    Wire(crate::wire::WireError),
}

impl NativeTransportError {
    /// Whether the attempt may succeed later without a change on this side:
    /// the network failed, or the server is still starting.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Retryable(_) => true,
            Self::Wire(error) => matches!(
                crate::link::LinkFailure::from_wire_error(error, false),
                crate::link::LinkFailure::Network(_) | crate::link::LinkFailure::ServerNotReady(_)
            ),
            Self::Terminal(_) | Self::AuthRejected(_) => false,
        }
    }
}

/// Factory implemented by `jazz-native-transport` (or another native shell).
///
/// The factory is passed at consumer composition points rather than registered
/// globally. CLI/server/NAPI therefore choose an adapter explicitly, and tests
/// can use an in-memory transport without compiling Tokio or TLS into core.
pub trait NativeTransportConnector: Send + Sync {
    fn connect(&self, request: NativeTransportRequest) -> NativeTransportFuture;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::TransportError;
    use std::sync::Mutex;

    struct NoopTransport;

    impl WireTransport for NoopTransport {
        fn send_frame(&mut self, _frame: Vec<u8>) -> Result<(), TransportError> {
            Ok(())
        }
        fn try_recv_frame(&mut self) -> Option<Vec<u8>> {
            None
        }
    }

    struct RecordingConnector(Mutex<Option<NativeTransportRequest>>);

    impl NativeTransportConnector for RecordingConnector {
        fn connect(&self, request: NativeTransportRequest) -> NativeTransportFuture {
            *self.0.lock().expect("record request") = Some(request);
            Box::pin(async {
                Ok(ConnectedNativeTransport {
                    transport: Box::new(NoopTransport),
                    protocol_version: 1,
                    features: 0,
                    terminal: Box::pin(std::future::pending()),
                })
            })
        }
    }

    #[test]
    // This internal test is necessary because the contract's observable effect
    // is handing composition inputs to an adapter; opening a real socket would
    // test Tokio/TLS rather than this featureless-core boundary.
    fn connector_receives_composition_inputs_without_a_socket_dependency() {
        let connector = RecordingConnector(Mutex::new(None));
        let app_id = AppId::random();
        let peer_identity = AuthorSubject::SYSTEM;
        let connected = futures::executor::block_on(connector.connect(NativeTransportRequest {
            requested_link:
                crate::tools::native_transport_connector::NativeTransportLink::OrdinarySession,
            server_url: "https://example.invalid".to_owned(),
            app_id,
            peer_identity,
            auth: AuthConfig::default(),
            authorization: None,
            bundle: None,
            wake: Arc::new(|| {}),
        }))
        .expect("connector result");

        assert_eq!(connected.protocol_version, 1);
        let request = connector
            .0
            .lock()
            .expect("recorded request")
            .take()
            .unwrap();
        assert_eq!(request.server_url, "https://example.invalid");
        assert_eq!(request.app_id, app_id);
        assert_eq!(request.peer_identity, peer_identity);
    }

    #[test]
    // This internal test is necessary because redaction is a diagnostic
    // boundary on this core-owned request type, before any public client can
    // observe the socket adapter.
    fn request_debug_redacts_all_authentication_material() {
        let marker = "native-connector-credential-marker-9af1";
        let request = NativeTransportRequest {
            requested_link:
                crate::tools::native_transport_connector::NativeTransportLink::OrdinarySession,
            server_url: "https://example.invalid".to_owned(),
            app_id: AppId::random(),
            peer_identity: AuthorSubject::SYSTEM,
            auth: AuthConfig {
                jwt_token: Some(marker.to_owned()),
                backend_secret: Some(marker.to_owned()),
                admin_secret: Some(marker.to_owned()),
                backend_session: Some(serde_json::json!({ "credential": marker })),
                local_first_founding: None,
                local_first_audience: None,
            },
            authorization: Some(format!("Bearer {marker}")),
            bundle: None,
            wake: Arc::new(|| {}),
        };

        let rendered = format!("{request:?}");
        assert!(rendered.contains("auth: \"<redacted>\""));
        assert!(!rendered.contains(marker));
    }
}
