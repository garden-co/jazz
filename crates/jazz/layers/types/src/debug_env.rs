//! Diagnostic environment switches.

use std::sync::OnceLock;

/// Whether covered-input and delivery tracing was enabled at first use.
pub fn covered_input_trace() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("JAZZ_COVERED_INPUT_TRACE").is_some())
}
