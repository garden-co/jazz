//! `text-merge-corpus generate|check|frozen [PATH]`
//!
//! - `generate` writes this build's corpus for `MERGE_FN` (only when
//!   introducing a version: a version's corpus is frozen once committed);
//! - `check` runs every vector of the file on this build (native, or
//!   `wasm32-wasip1` under a WASI runtime) and fails on any difference;
//! - `frozen` also requires the file to be exactly what the generator
//!   writes, so the generator and the committed file cannot drift.
//!
//! PATH defaults to the corpus of the current `MERGE_FN`, relative to the
//! `jazz-text` crate.

use jazz_text_conformance::{Corpus, check, corpus_path, generate, to_json};
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let default_path = format!("{}/../{}", env!("CARGO_MANIFEST_DIR"), corpus_path());
    let path = args.get(1).cloned().unwrap_or(default_path);
    match args.first().map(String::as_str) {
        Some("generate") => {
            let corpus = generate();
            std::fs::write(&path, to_json(&corpus)).expect("write corpus");
            println!("wrote {} vectors to {path}", corpus.vectors.len());
            ExitCode::SUCCESS
        }
        Some(mode @ ("check" | "frozen")) => {
            let text = std::fs::read_to_string(&path).expect("read corpus");
            let corpus: Corpus = serde_json::from_str(&text).expect("parse corpus");
            let failures = check(&corpus);
            for failure in &failures {
                eprintln!(
                    "MISMATCH {}: expected {:?}, got {:?}",
                    failure.name, failure.expected, failure.got
                );
            }
            println!(
                "{} of {} vectors match (merge_fn {})",
                corpus.vectors.len() - failures.len(),
                corpus.vectors.len(),
                corpus.merge_fn
            );
            if !failures.is_empty() {
                return ExitCode::FAILURE;
            }
            if mode == "frozen" && to_json(&generate()) != text {
                eprintln!(
                    "{path} is not what the generator writes: the generator changed, \
                     or the file was edited. A version's corpus is frozen; a change \
                     to its outputs is a new MERGE_FN."
                );
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        _ => {
            eprintln!("usage: text-merge-corpus generate|check|frozen [PATH]");
            ExitCode::FAILURE
        }
    }
}
