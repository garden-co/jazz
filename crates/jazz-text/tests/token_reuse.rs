//! A merge that reuses tokens kept from earlier merges ([`merge_with`])
//! returns what [`merge`] returns, byte for byte: over the whole `MERGE_FN`
//! 1 conformance corpus, with one cache shared across its vectors in
//! either order, and along fuzzed chains of large values edited the way an
//! authority sees them (each merge's held value the last one's result, each
//! base the last write as sent).

use jazz_text::{MERGE_WORK_BUDGET, TextFormat, TokenCache, merge, merge_with};

fn format(name: &str) -> TextFormat {
    match name {
        "plain" => TextFormat::Plain,
        "markdown" => TextFormat::Markdown,
        "html" => TextFormat::Html,
        other => panic!("format {other}"),
    }
}

#[test]
fn the_conformance_corpus_merges_alike_with_kept_tokens() {
    let corpus: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/text_merge_vectors_v1.json")).unwrap();
    let budget = corpus["default_budget"].as_u64().unwrap();
    let vectors = corpus["vectors"].as_array().unwrap();
    for order in [false, true] {
        let mut cache = TokenCache::keeping_every_value();
        let in_order: Vec<&serde_json::Value> = if order {
            vectors.iter().rev().collect()
        } else {
            vectors.iter().collect()
        };
        for vector in in_order {
            let format = format(vector["format"].as_str().unwrap());
            let [base, held, sent] = ["base", "held", "sent"].map(|k| vector[k].as_str().unwrap());
            // Budget vectors pin the work count to the step: reused tokens
            // must leave it unchanged.
            let budget = vector["budget"].as_u64().unwrap_or(budget);
            let kept = merge_with(1, format, base, held, sent, budget, &mut cache).unwrap();
            assert_eq!(
                kept.as_deref(),
                vector["result"].as_str(),
                "{}",
                vector["name"]
            );
        }
    }
}

/// xorshift, so a failure replays.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

const PIECES: &[&str] = &[
    "the",
    "quick",
    "brown",
    "fox",
    "Wörter",
    "42",
    "1. ",
    "2) ",
    " ",
    " ",
    " ",
    "\n",
    "\n\n",
    "**",
    "_",
    "`",
    "# ",
    "> ",
    "- ",
    "[",
    "](http://x.y/z)",
    ")",
    "![",
    "<p>",
    "</p>",
    "<b>",
    "</b>",
    "<",
    ">",
    "&amp;",
    "&",
    ";",
    ".",
    ",",
    "é",
    "e\u{301}",
    "\u{200d}",
    "👩\u{200d}💻",
    "🇫🇷",
    "👍🏽",
    "日本語",
    "ไทย",
];

fn floor(text: &str, mut at: usize) -> usize {
    while !text.is_char_boundary(at) {
        at -= 1;
    }
    at
}

/// `text` with a keystroke-sized edit in paragraph-sized region `region`
/// (of 8), so two writers' edits mostly fall apart.
fn typed(rng: &mut Rng, text: &str, region: usize) -> String {
    let mut text = text.to_owned();
    for _ in 0..1 + rng.below(4) {
        let span = text.len() / 8;
        let at = floor(&text, region * span + rng.below(span.max(1)));
        let end = floor(&text, (at + rng.below(3)).min(text.len())).max(at);
        let insert: String = (0..rng.below(3))
            .map(|_| PIECES[rng.below(PIECES.len())])
            .collect();
        text.replace_range(at..end, &insert);
    }
    text
}

#[test]
fn chains_of_large_values_merge_alike_with_kept_tokens() {
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    for round in 0..12 {
        let format = [TextFormat::Plain, TextFormat::Markdown, TextFormat::Html][round % 3];
        let start: String = (0..4000 + rng.below(8000))
            .map(|_| PIECES[rng.below(PIECES.len())])
            .collect();
        let mut cache = TokenCache::new();
        // Writer 0 chains its edits on what it last sent (an offline chain,
        // or a writer whose merges have not reached it yet); the others
        // edit the held value.
        let mut held = start.clone();
        let mut sent = start;
        for step in 0..40 {
            let base = sent.clone();
            let region = 1 + rng.below(7);
            held = typed(&mut rng, &held, region);
            sent = typed(&mut rng, &base, 0);
            let fresh = merge(1, format, &base, &held, &sent, MERGE_WORK_BUDGET).unwrap();
            let kept = merge_with(
                1,
                format,
                &base,
                &held,
                &sent,
                MERGE_WORK_BUDGET,
                &mut cache,
            )
            .unwrap();
            assert_eq!(kept, fresh, "round {round}, step {step}");
            if let Some(merged) = fresh {
                held = merged;
            }
        }
    }
}
