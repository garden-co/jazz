//! `internal_text_merge_conformance_vector`, the export the Swift (iOS simulator) and
//! Kotlin (Android emulator) conformance tests call, reproduces the frozen
//! text merge corpus natively and refuses unknown versions and formats.

use jazz_ffi::{JazzError, internal_text_merge_conformance_vector};

/// Every vector of `text_merge_vectors_v1.json` through jazz-ffi's export
/// gives the pinned result; version 2 is `NotSupported`, an unknown format
/// `Refused`.
#[test]
fn the_conformance_export_reproduces_the_corpus() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../jazz-text/fixtures/text_merge_vectors_v1.json"
    );
    let corpus: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).expect("corpus")).expect("json");
    let merge_fn = corpus["merge_fn"].as_u64().expect("merge_fn") as u32;
    let default_budget = corpus["default_budget"].as_u64().expect("budget");
    let text = |value: &serde_json::Value| value.as_str().expect("string").to_owned();
    for vector in corpus["vectors"].as_array().expect("vectors") {
        let got = internal_text_merge_conformance_vector(
            merge_fn,
            text(&vector["format"]),
            text(&vector["base"]),
            text(&vector["held"]),
            text(&vector["sent"]),
            vector["budget"].as_u64().unwrap_or(default_budget),
        )
        .expect("merges");
        assert_eq!(
            got.as_deref(),
            vector["result"].as_str(),
            "{}",
            vector["name"]
        );
    }
    let refused = |merge_fn: u32, format: &str| {
        internal_text_merge_conformance_vector(
            merge_fn,
            format.into(),
            "a".into(),
            "b".into(),
            "c".into(),
            100,
        )
    };
    assert!(matches!(
        refused(2, "plain"),
        Err(JazzError::NotSupported { .. })
    ));
    assert!(matches!(refused(1, "rtf"), Err(JazzError::Refused { .. })));
}
