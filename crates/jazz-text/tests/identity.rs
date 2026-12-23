//! `merge(x, x, y) == y`: a merge whose held value is its base gives back
//! the write as sent, byte for byte, for every format of `MERGE_FN` 1.
//! Core relies on it to take the fast path where the held value is the
//! base (SPEC 4 §4.3, E2EE §5.7 "Determinism").

use jazz_text::{MERGE_WORK_BUDGET, TextFormat, try_merge3_within};

fn format(name: &str) -> TextFormat {
    match name {
        "plain" => TextFormat::Plain,
        "markdown" => TextFormat::Markdown,
        "html" => TextFormat::Html,
        other => panic!("format {other}"),
    }
}

/// Every case must run the merge: a merge past the budget gives back `y`
/// without merging, which would pass without showing anything.
fn holds(format: TextFormat, x: &str, y: &str) -> Result<(), String> {
    match try_merge3_within(format, x, x, y, MERGE_WORK_BUDGET) {
        None => Err(format!(
            "{format:?}: merge({x:?}, {x:?}, {y:?}) ran past the budget"
        )),
        Some(merged) if merged == y => Ok(()),
        Some(merged) => Err(format!(
            "{format:?}: merge({x:?}, {x:?}, {y:?}) = {merged:?}"
        )),
    }
}

#[test]
fn a_merge_over_an_unchanged_held_value_is_the_write_as_sent_across_the_corpus() {
    let corpus: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/text_merge_vectors_v1.json")).unwrap();
    let mut failures = Vec::new();
    let mut checked = 0;
    for vector in corpus["vectors"].as_array().unwrap() {
        let format = format(vector["format"].as_str().unwrap());
        let texts: Vec<&str> = ["base", "held", "sent", "result"]
            .iter()
            .filter_map(|k| vector[*k].as_str())
            .collect();
        for x in &texts {
            for y in &texts {
                checked += 1;
                if let Err(e) = holds(format, x, y) {
                    failures.push(e);
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {checked}:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn a_merge_over_an_unchanged_held_value_is_the_write_as_sent_under_fuzzing() {
    const PIECES: &[&str] = &[
        "a",
        "b",
        "word",
        " ",
        "  ",
        "\n",
        "\n\n",
        ".",
        ",",
        "é",
        "👍🏽",
        "日本",
        "<b>",
        "</b>",
        "<i>",
        "</p>",
        "<br/>",
        "&amp;",
        "&",
        "<",
        ">",
        "](",
        "[link](http://x)",
        "**",
        "_",
        "`",
        "- ",
        "1. ",
        "# ",
        "> ",
        "the quick brown fox",
        "\u{301}",
        "\u{200d}",
    ];
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % n as u64) as usize
    };
    let mut failures = Vec::new();
    for round in 0..20_000 {
        let len = next(12);
        let x: String = (0..len).map(|_| PIECES[next(PIECES.len())]).collect();
        // y: an edit of x, or something unrelated.
        let y = if round % 4 == 0 {
            (0..next(12)).map(|_| PIECES[next(PIECES.len())]).collect()
        } else {
            let mut y = x.clone();
            for _ in 0..1 + next(3) {
                let boundaries: Vec<usize> =
                    (0..=y.len()).filter(|i| y.is_char_boundary(*i)).collect();
                let at = boundaries[next(boundaries.len())];
                if next(2) == 0 {
                    y.insert_str(at, PIECES[next(PIECES.len())]);
                } else {
                    let end = boundaries[(boundaries.iter().position(|b| *b == at).unwrap()
                        + next(4))
                    .min(boundaries.len() - 1)];
                    y.replace_range(at..end, "");
                }
            }
            y
        };
        for format in [TextFormat::Plain, TextFormat::Markdown, TextFormat::Html] {
            if let Err(e) = holds(format, &x, &y) {
                failures.push(e);
            }
        }
        if failures.len() > 20 {
            break;
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
