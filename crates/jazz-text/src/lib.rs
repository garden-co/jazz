//! Text primitives shared by Jazz's authority and its clients.
//!
//! - [`merge3`]: the authority's merge of a text-merging column (SPEC 4 §4.3).
//! - [`Anchor`] and [`Range`]: a position or span in a text value that any
//!   holder of a newer value can find again, with no history: each carries
//!   the text around it (W3C text quote selectors). Tools and LLMs can author
//!   them from the current value alone.
//!
//!   Positions count UTF-16 code units (JavaScript, Kotlin), and the `_utf8`
//!   methods take and return UTF-8 byte offsets (`str` indices) instead, as
//!   Rust and Go count them. Either way the anchor itself is the same, so
//!   hosts that count differently share them.
//!
//! Neither depends on storage, so both also build for WASM and native hosts.
//!
//! # Merge-function versions
//!
//! A text merge is part of what replicas agree on: every node that merges a
//! column must reach the same bytes. So the merge is versioned. [`MERGE_FN`]
//! is the version this build writes; [`merge`] runs any version it still
//! implements and refuses others with [`Unsupported`]. A column records the
//! version it merges with (SPEC 4 §4.3, E2EE §5.7), so a change that alters
//! any merge's output is a new version, added beside the old one, which
//! stays implemented while any deployed app pins it.
//!
//! # Determinism
//!
//! Every platform runs this one implementation (natively, in WASM, through
//! `jazz-ffi`), and a version's result is a function of its inputs alone.
//! On the merge path ([`merge`] and what it calls; anchors and ranges, which
//! score with `f64`, are not on it):
//!
//! - Unicode and word tables are this crate's own, never the toolchain's
//!   (`char::is_whitespace`, `is_alphabetic` and the like change with Rust's
//!   Unicode version);
//! - values merge as their UTF-8 bytes, with no normalisation;
//! - no floating point, and no `HashMap`/`HashSet` iteration order reaches a
//!   result (maps are looked up, or their contents sorted);
//! - work counts, and any arithmetic combining several values' lengths
//!   (sums, products, Myers diagonals), are in `u64`/`i64`, the same on
//!   wasm32 as on 64-bit targets; indices bounded by a single value's
//!   length may be `usize`;
//! - no fallback depends on stack depth, allocation or time: diffs run on
//!   explicit stacks, and the one depth bound (`MAX_ANCHOR_DEPTH`) counts
//!   recursion levels, not bytes of stack.
//!
//! The conformance corpus (`fixtures/text_merge_vectors_v<MERGE_FN>.json`,
//! `jazz-text-conformance`) pins each version's results, and every shipped
//! artifact must reproduce it.

mod anchor;
mod merge;
mod range;
mod tokens;

pub use anchor::{Anchor, CONTEXT_UNITS, Resolved, Side};
pub use merge::{MERGE_WORK_BUDGET, merge3, merge3_within, try_merge3, try_merge3_within};
pub use tokens::TokenCache;

/// The merge-function version this build writes: the one new columns take.
pub const MERGE_FN: u32 = 1;

/// Every merge-function version this build implements, oldest first.
pub const SUPPORTED_MERGE_FNS: &[u32] = &[1];

/// Whether this build implements merge-function `version`.
pub fn supports_merge_fn(version: u32) -> bool {
    SUPPORTED_MERGE_FNS.contains(&version)
}

/// A merge-function version this build does not implement. A client shows
/// such a column's cells as unsupported (`unsupported-format`) and never
/// merges or resolves them; an authority refuses to merge it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unsupported {
    /// The version asked for.
    pub version: u32,
}

impl std::fmt::Display for Unsupported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "text merge function version {} is not supported by this build (it implements {:?})",
            self.version, SUPPORTED_MERGE_FNS
        )
    }
}

impl std::error::Error for Unsupported {}

/// The three-way merge of `held` and `sent`, both made from `base`, by
/// merge-function `version`, within `budget` diff steps: `Ok(None)` past
/// the budget (the caller then keeps `sent` as sent), or [`Unsupported`]
/// for a version this build does not implement.
///
/// Version 1 is [`try_merge3_within`].
pub fn merge(
    version: u32,
    format: TextFormat,
    base: &str,
    held: &str,
    sent: &str,
    budget: u64,
) -> Result<Option<String>, Unsupported> {
    match version {
        1 => Ok(try_merge3_within(format, base, held, sent, budget)),
        _ => Err(Unsupported { version }),
    }
}

/// [`merge`], cutting values into tokens with `cache`: a value that
/// differs from one the cache kept by a few edits reuses its tokens (see
/// [`TokenCache`]). The result is [`merge`]'s, byte for byte; only the time
/// differs. An authority that merges one large value over and over (each
/// write's held value the last merge's result, each chained write's base
/// the write before it) keeps one cache across its merges.
///
/// A [`TokenCache`]'s entries are not tagged with the merge-function
/// version: they are cuts by this version's tokenizer. A future version
/// that cuts differently needs a cache of its own, never one shared with
/// version 1's merges.
pub fn merge_with(
    version: u32,
    format: TextFormat,
    base: &str,
    held: &str,
    sent: &str,
    budget: u64,
    cache: &mut TokenCache,
) -> Result<Option<String>, Unsupported> {
    match version {
        1 => Ok(merge::try_merge3_tokenized(
            format,
            base,
            held,
            sent,
            budget,
            &mut |format, text| cache.tokenize(format, text),
        )),
        _ => Err(Unsupported { version }),
    }
}
pub use range::{Range, ResolvedRange};

/// A UTF-8 byte offset given to a `_utf8` method that is not on a char
/// boundary of the text: inside a code point, or past its end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotCharBoundary {
    /// The offset refused.
    pub offset: usize,
}

impl std::fmt::Display for NotCharBoundary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "UTF-8 offset {} is not on a char boundary of the text",
            self.offset
        )
    }
}

impl std::error::Error for NotCharBoundary {}

/// The UTF-16 offset of the UTF-8 byte offset `byte` of `text`.
pub(crate) fn utf8_to_utf16(text: &str, byte: usize) -> Result<usize, NotCharBoundary> {
    if !text.is_char_boundary(byte) {
        return Err(NotCharBoundary { offset: byte });
    }
    Ok(text[..byte].encode_utf16().count())
}

/// The UTF-8 byte offset of the UTF-16 offset `units` of `text`, rounded
/// down to a char boundary and clamped to its end.
pub(crate) fn utf16_to_utf8(text: &str, units: usize) -> usize {
    let mut counted = 0;
    for (byte, character) in text.char_indices() {
        counted += character.len_utf16();
        if counted > units {
            return byte;
        }
    }
    text.len()
}

/// How a text-merging column's values are cut into the units a merge never
/// splits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextFormat {
    /// Words, whitespace and other characters.
    Plain,
    /// Plain units, plus delimiter runs, list markers and link targets.
    Markdown,
    /// Plain units, plus tags and entities.
    Html,
}

impl TextFormat {
    /// The format's name in the conformance corpus and host bindings:
    /// `plain`, `markdown` or `html`.
    pub fn name(self) -> &'static str {
        match self {
            TextFormat::Plain => "plain",
            TextFormat::Markdown => "markdown",
            TextFormat::Html => "html",
        }
    }

    /// The format named `name` ([`TextFormat::name`]).
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "plain" => Some(TextFormat::Plain),
            "markdown" => Some(TextFormat::Markdown),
            "html" => Some(TextFormat::Html),
            _ => None,
        }
    }
}

/// One conformance-corpus vector's merge as a host binding runs it, with
/// the format by name and the budget as a decimal string (it is a `u64`,
/// wider than a JavaScript number): `Ok(None)` past the budget, `Err` for an
/// unknown format, version or malformed budget. The bindings' test-only
/// corpus hooks call this, so every artifact runs the corpus through the
/// same entry point as Core.
#[doc(hidden)]
pub fn merge_for_corpus(
    version: u32,
    format: &str,
    base: &str,
    held: &str,
    sent: &str,
    budget: &str,
) -> Result<Option<String>, String> {
    let format =
        TextFormat::from_name(format).ok_or_else(|| format!("unknown text format {format:?}"))?;
    let budget: u64 = budget
        .parse()
        .map_err(|_| format!("budget {budget:?} is not a u64 decimal"))?;
    merge(version, format, base, held, sent, budget).map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::{
        MERGE_FN, MERGE_WORK_BUDGET, NotCharBoundary, SUPPORTED_MERGE_FNS, TextFormat, Unsupported,
        merge, supports_merge_fn, try_merge3_within, utf8_to_utf16, utf16_to_utf8,
    };

    /// Version 1 is today's merge, budget fallback included; a version this
    /// build does not implement is refused with a typed error, never merged
    /// by another version.
    #[test]
    fn merge_runs_known_versions_and_refuses_others() {
        assert_eq!(MERGE_FN, 1);
        assert_eq!(SUPPORTED_MERGE_FNS, &[1]);
        let (base, held, sent) = ("The cat sat.", "The black cat sat.", "The cat slept.");
        for budget in [0, 10, MERGE_WORK_BUDGET] {
            assert_eq!(
                merge(1, TextFormat::Plain, base, held, sent, budget),
                Ok(try_merge3_within(
                    TextFormat::Plain,
                    base,
                    held,
                    sent,
                    budget
                ))
            );
        }
        assert_eq!(
            merge(1, TextFormat::Plain, base, held, sent, MERGE_WORK_BUDGET),
            Ok(Some("The black cat slept.".to_owned()))
        );
        for version in [0, 2, u32::MAX] {
            assert!(!supports_merge_fn(version));
            assert_eq!(
                merge(
                    version,
                    TextFormat::Plain,
                    base,
                    held,
                    sent,
                    MERGE_WORK_BUDGET
                ),
                Err(Unsupported { version })
            );
        }
    }

    #[test]
    fn utf8_and_utf16_offsets_convert_on_char_boundaries() {
        // "é" is 2 bytes / 1 unit, "😀" 4 bytes / 2 units.
        let text = "aé😀b";
        for (byte, unit) in [(0, 0), (1, 1), (3, 2), (7, 4), (8, 5)] {
            assert_eq!(utf8_to_utf16(text, byte), Ok(unit));
            assert_eq!(utf16_to_utf8(text, unit), byte);
        }
        for byte in [2, 4, 5, 6, 9] {
            assert_eq!(
                utf8_to_utf16(text, byte),
                Err(NotCharBoundary { offset: byte })
            );
        }
        // Inside the surrogate pair rounds down; past the end clamps.
        assert_eq!(utf16_to_utf8(text, 3), 3);
        assert_eq!(utf16_to_utf8(text, 99), text.len());
    }
}
