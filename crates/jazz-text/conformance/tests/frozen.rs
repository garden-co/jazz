//! The conformance corpus of each merge-function version is frozen.
//!
//! `fixtures/text_merge_vectors_v<N>.json` pins version N's results. This
//! build must reproduce every vector of every version it implements, and
//! for the current version the file must be exactly what the generator
//! writes. A change that fails here alters merge results: it is a new
//! `MERGE_FN` with its own corpus, not a regenerated one.

use jazz_text::{MERGE_FN, SUPPORTED_MERGE_FNS};
use sha2::{Digest, Sha256};

/// Each version's committed corpus, by SHA-256. Written once, when the
/// version's corpus is introduced, and never changed: a merge change plus a
/// regenerated corpus fails here, not only in review of the fixture diff.
const FROZEN: &[(u32, &str)] = &[(
    1,
    "825f265266f58c4029421869d569edcaa9a25304c47df2a64a189d2113264e74",
)];
use jazz_text_conformance::{CORPUS_FORMAT, Corpus, check, corpus_path, generate, to_json};

fn read(version: u32) -> (String, Corpus) {
    let path = format!(
        "{}/../fixtures/text_merge_vectors_v{version}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    let corpus = serde_json::from_str(&text).unwrap_or_else(|e| panic!("{path}: {e}"));
    (text, corpus)
}

/// Every implemented version's corpus passes on this build, vector for
/// vector, over-budget results included.
#[test]
fn every_supported_version_reproduces_its_corpus() {
    for &version in SUPPORTED_MERGE_FNS {
        let (text, corpus) = read(version);
        let pinned = FROZEN
            .iter()
            .find(|(frozen, _)| *frozen == version)
            .unwrap_or_else(|| panic!("merge_fn {version} has no pinned corpus hash"));
        let digest: String = Sha256::digest(text.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(
            digest, pinned.1,
            "text_merge_vectors_v{version}.json changed: a version's corpus is frozen"
        );
        assert_eq!(corpus.format, CORPUS_FORMAT);
        assert_eq!(corpus.merge_fn, version);
        let failures = check(&corpus);
        assert!(
            failures.is_empty(),
            "merge_fn {version}: {} of {} vectors differ, first: {:?}",
            failures.len(),
            corpus.vectors.len(),
            failures.first()
        );
    }
}

/// The current version's corpus is the generator's output, byte for byte,
/// and covers what the determinism rules require: each format, NULs,
/// adversarial Unicode, and merges at exactly the budget and one step
/// short of it.
#[test]
fn current_corpus_is_frozen_and_complete() {
    let (text, corpus) = read(MERGE_FN);
    assert!(corpus_path().ends_with(&format!("_v{MERGE_FN}.json")));
    assert!(
        to_json(&generate()) == text,
        "the generator no longer writes the committed corpus for MERGE_FN {MERGE_FN}"
    );
    let has =
        |pred: &dyn Fn(&jazz_text_conformance::Vector) -> bool| corpus.vectors.iter().any(pred);
    for format in ["plain", "markdown", "html"] {
        assert!(has(&|v| v.format == format), "no {format} vector");
    }
    assert!(has(&|v| v.base.contains('\0') || v.held.contains('\0')));
    assert!(has(&|v| v.held.contains('\u{200d}')), "no ZWJ sequence");
    assert!(
        has(&|v| v.base.chars().any(|c| c as u32 > 0xFFFF)),
        "no astral char"
    );
    let exact = corpus
        .vectors
        .iter()
        .filter(|v| v.name.ends_with(" exact"))
        .count();
    let over = corpus
        .vectors
        .iter()
        .filter(|v| v.name.ends_with(" one over") && v.result.is_none())
        .count();
    assert!(
        exact >= 60 && over == exact,
        "{exact} exact-budget, {over} one-over"
    );
}
