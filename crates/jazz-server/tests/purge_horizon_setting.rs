//! `JAZZ_PURGE_HORIZON_MS`: how long the server keeps a deleted key
//! delivery before it purges it. A value that is not a whole number of
//! milliseconds stops the server at startup, naming the setting, instead
//! of keeping deleted rows for another time than the operator asked.
//!
//! This test binary holds only this test: it sets a process environment
//! variable, which tests sharing a process would race on.

use jazz_server::JazzServer;

/// The operator mistypes the horizon: the server refuses to start, saying
/// what it needs. Unset, or a whole number of milliseconds, it starts.
#[tokio::test]
async fn a_malformed_purge_horizon_stops_the_server_at_startup() {
    let set = |value: Option<&str>| {
        // SAFETY: this binary runs no other test, so nothing reads the
        // environment concurrently.
        unsafe {
            match value {
                Some(value) => std::env::set_var("JAZZ_PURGE_HORIZON_MS", value),
                None => std::env::remove_var("JAZZ_PURGE_HORIZON_MS"),
            }
        }
    };
    for bad in ["30d", "-1", "1.5", ""] {
        set(Some(bad));
        let error = JazzServer::builder()
            .start()
            .await
            .err()
            .unwrap_or_else(|| panic!("the server started with JAZZ_PURGE_HORIZON_MS={bad:?}"));
        assert!(
            error.contains("JAZZ_PURGE_HORIZON_MS must be a whole number of milliseconds")
                && error.contains(&format!("{bad:?}")),
            "{bad:?}: {error}"
        );
    }
    for good in [Some("0"), Some(" 3600000 "), None] {
        set(good);
        let server = JazzServer::builder()
            .start()
            .await
            .unwrap_or_else(|error| panic!("{good:?}: {error}"));
        drop(server);
    }
}
