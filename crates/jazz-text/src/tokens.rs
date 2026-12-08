//! Tokens kept across merges, so a merge reuses the cuts of values that
//! earlier merges cut and that differ from its own by a few edits.
//!
//! An authority merges the values of one note over and over: on a live note
//! each write's held value is the previous merge's result, and along an
//! offline chain each commit's base is the commit before it as sent. Cutting
//! a value into tokens is most of a large merge's work that it does not
//! share with any other value, and it is repeated for every one of them.
//!
//! [`TokenCache`] keeps the cuts of the last few values it saw. A value is
//! cut by taking the kept value it shares the longest prefix and suffix
//! with, keeping that value's tokens up to well before the first differing
//! byte, cutting again from there, and taking the kept value's tokens again
//! (shifted) from the first cut that lands on one of them inside the shared
//! suffix. The tokens are the ones [`tokenize`] makes, always:
//!
//! - [`tokenize`] cuts from the start, and each cut depends only on the text
//!   from that cut to the end and on whether the token before it ended a
//!   line ([`token_len`]). So once a recut reaches a cut the kept value also
//!   has, at the same place in the shared suffix (where the byte before it,
//!   and so whether it ends a line, is shared too), every later cut is the
//!   kept value's.
//! - A cut looks at most [`LOOKAHEAD`] bytes past the token it makes: the
//!   longest scan is for the end of a tag or link destination,
//!   [`TAG_MAX_BYTES`] from where the token starts; every other look is a
//!   character or two past its end. A kept token that ends that far before
//!   the first differing byte was cut from shared bytes alone, so it is the
//!   new value's too.
//!
//! Nothing here changes a merge's result: [`crate::merge_with`] returns what
//! [`crate::merge`] returns, and the tests check cut for cut against
//! [`tokenize`].

use crate::TextFormat;
use crate::merge::{TAG_MAX_BYTES, token_len, tokenize};

/// How far past a token's end cutting it may look (see the module docs),
/// with room to spare: a kept token that ends this far before the first
/// differing byte is reused as it is.
const LOOKAHEAD: usize = 2 * TAG_MAX_BYTES;

/// Values shorter than this are cut afresh: cutting them costs less than
/// keeping them.
const KEPT_MIN_BYTES: usize = 4 * 1024;

/// The most values a cache keeps.
const KEPT_MAX: usize = 6;

/// The most bytes a cache keeps: each value's text, and 4 bytes per token.
const KEPT_MAX_BYTES: usize = 16 << 20;

/// The tokens of the last few values merged, to cut the next ones faster.
/// Its contents never change what a merge returns, only how fast.
pub struct TokenCache {
    /// Oldest first.
    kept: Vec<Kept>,
    bytes: usize,
    /// Values shorter than this are cut afresh and not kept.
    min_bytes: usize,
}

struct Kept {
    format: TextFormat,
    /// The value's bytes: wiped when dropped, since a client keeps the
    /// plaintext of encrypted values here.
    text: Vec<u8>,
    /// Where each token ends, in bytes; the last is `text.len()`.
    ends: Vec<u32>,
}

impl Drop for Kept {
    /// Wipe the value's bytes and its token ends (which say where its
    /// words break) before they are freed, as a client wipes the plaintext
    /// it derives (`Zeroizing`). Best effort: `black_box` keeps the wipes
    /// from being dropped as dead stores.
    fn drop(&mut self) {
        self.text.fill(0);
        self.ends.fill(0);
        std::hint::black_box((&self.text, &self.ends));
    }
}

impl Kept {
    fn bytes(&self) -> usize {
        self.text.len() + 4 * self.ends.len()
    }
}

impl Default for TokenCache {
    fn default() -> Self {
        Self {
            kept: Vec::new(),
            bytes: 0,
            min_bytes: KEPT_MIN_BYTES,
        }
    }
}

impl TokenCache {
    /// An empty cache.
    pub fn new() -> Self {
        Self::default()
    }

    /// Forget every kept value (their bytes wiped).
    pub fn clear(&mut self) {
        self.kept.clear();
        self.bytes = 0;
    }

    /// An empty cache that keeps values of any length, so tests reach the
    /// reuse paths with small values.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn keeping_every_value() -> Self {
        Self {
            min_bytes: 1,
            ..Self::default()
        }
    }

    /// `text` cut into the tokens [`tokenize`] cuts it into, reusing the
    /// kept value closest to it, and kept for later values.
    pub(crate) fn tokenize<'a>(&mut self, format: TextFormat, text: &'a str) -> Vec<&'a str> {
        if text.len() < self.min_bytes || u32::try_from(text.len()).is_err() {
            return tokenize(format, text);
        }
        let closest = self
            .kept
            .iter()
            .enumerate()
            .filter(|(_, kept)| kept.format == format)
            .map(|(at, kept)| {
                let (prefix, suffix) = shared_ends(&kept.text, text.as_bytes());
                (prefix + suffix, at, prefix, suffix)
            })
            .max_by_key(|&(shared, at, ..)| (shared, at));
        let ends = match closest {
            Some((_, at, prefix, _))
                if prefix == text.len() && self.kept[at].text.len() == text.len() =>
            {
                // The same value again: newest now.
                let kept = self.kept.remove(at);
                let tokens = slices(text, &kept.ends);
                self.kept.push(kept);
                return tokens;
            }
            Some((shared, at, prefix, suffix)) if shared > 0 => {
                let kept = &self.kept[at];
                recut(format, &kept.text, &kept.ends, text, prefix, suffix)
            }
            _ => cut(format, text),
        };
        let tokens = slices(text, &ends);
        self.keep(Kept {
            format,
            text: text.as_bytes().to_vec(),
            ends,
        });
        tokens
    }

    fn keep(&mut self, kept: Kept) {
        if kept.bytes() > KEPT_MAX_BYTES {
            return;
        }
        while self.kept.len() >= KEPT_MAX || self.bytes + kept.bytes() > KEPT_MAX_BYTES {
            let dropped = self.kept.remove(0);
            self.bytes -= dropped.bytes();
        }
        self.bytes += kept.bytes();
        self.kept.push(kept);
    }
}

/// How many leading and trailing bytes `a` and `b` share, the two not
/// overlapping in either. Compared a block at a time (a slice compare),
/// then byte by byte inside the first block that differs.
fn shared_ends(a: &[u8], b: &[u8]) -> (usize, usize) {
    const BLOCK: usize = 64;
    let len = a.len().min(b.len());
    let mut prefix = 0;
    while prefix + BLOCK <= len && a[prefix..prefix + BLOCK] == b[prefix..prefix + BLOCK] {
        prefix += BLOCK;
    }
    prefix += a[prefix..len]
        .iter()
        .zip(&b[prefix..len])
        .take_while(|(x, y)| x == y)
        .count();
    let room = len - prefix;
    let (a_end, b_end) = (a.len(), b.len());
    let mut suffix = 0;
    while suffix + BLOCK <= room
        && a[a_end - suffix - BLOCK..a_end - suffix] == b[b_end - suffix - BLOCK..b_end - suffix]
    {
        suffix += BLOCK;
    }
    suffix += a[prefix..a_end - suffix]
        .iter()
        .rev()
        .zip(b[prefix..b_end - suffix].iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    (prefix, suffix)
}

/// The token ends of `text`, given that its first `prefix` and last
/// `suffix` bytes are `old`'s, which `old_ends` cuts.
fn recut(
    format: TextFormat,
    old: &[u8],
    old_ends: &[u32],
    text: &str,
    prefix: usize,
    suffix: usize,
) -> Vec<u32> {
    // The kept tokens cut from shared bytes alone.
    let safe = prefix.saturating_sub(LOOKAHEAD);
    let reused = old_ends.partition_point(|&end| end as usize <= safe);
    let mut ends = Vec::with_capacity(old_ends.len() + 16);
    ends.extend_from_slice(&old_ends[..reused]);
    let mut at = ends.last().map_or(0, |&end| end as usize);
    let mut line_start = at == 0 || text.as_bytes()[at - 1] == b'\n';
    // Cut on until a cut in the shared suffix is one of the kept value's.
    let suffix_start = text.len() - suffix;
    let old_suffix_start = old.len() - suffix;
    while at < text.len() {
        let end = at + token_len(format, &text[at..], line_start);
        ends.push(end as u32);
        line_start = text.as_bytes()[end - 1] == b'\n';
        at = end;
        if end > suffix_start {
            let old_end = (end - suffix_start + old_suffix_start) as u32;
            if let Ok(found) = old_ends.binary_search(&old_end) {
                let shift = |end: u32| (end as usize - old_suffix_start + suffix_start) as u32;
                ends.extend(old_ends[found + 1..].iter().map(|&end| shift(end)));
                return ends;
            }
        }
    }
    ends
}

/// The token ends of `text`, cut afresh.
fn cut(format: TextFormat, text: &str) -> Vec<u32> {
    let mut end = 0;
    tokenize(format, text)
        .into_iter()
        .map(|token| {
            end += token.len();
            end as u32
        })
        .collect()
}

/// `text`'s tokens, given where each ends.
fn slices<'a>(text: &'a str, ends: &[u32]) -> Vec<&'a str> {
    let mut start = 0;
    ends.iter()
        .map(|&end| {
            let token = &text[start..end as usize];
            start = end as usize;
            token
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A small deterministic generator (xorshift), so failures replay.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    /// Pieces that exercise every rule of a cut: words, digits and list
    /// numbers, markdown delimiter runs, links, images, tags, entities,
    /// line starts, combining marks, joiners, flags, skin tones, scripts
    /// without spaces, and long runs that a recut must cross.
    const PIECES: &[&str] = &[
        "word",
        "Wörter",
        "x",
        "42",
        "1. ",
        "12) ",
        "3.",
        " ",
        "  ",
        "\n",
        "\n\n",
        "\t",
        "*",
        "**",
        "***",
        "_",
        "~~",
        "`",
        "```",
        "#",
        "## ",
        "=",
        "---",
        ">",
        "+",
        "|",
        "[",
        "]",
        "](",
        ")",
        "](http://example.com/a)",
        "![",
        "<",
        ">",
        "<p>",
        "</p>",
        "<a href=\"x\">",
        "<br/>",
        "&",
        "&amp;",
        "&#123;",
        ";",
        "e\u{301}",
        "\u{200d}",
        "👩\u{200d}💻",
        "🇫🇷",
        "🇫",
        "👍🏽",
        "日本語",
        "の",
        "ไทย",
        ",",
        ".",
        "!",
        "?",
        "-",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ];

    fn text(rng: &mut Rng, pieces: usize) -> String {
        let mut text = String::new();
        for _ in 0..pieces {
            text.push_str(PIECES[rng.below(PIECES.len())]);
        }
        // An unclosed `<` or `](` far from its `>` or `)`: scans that reach
        // TAG_MAX_BYTES.
        if rng.below(4) == 0 {
            let at = floor_boundary(&text, rng.below(text.len() + 1));
            text.insert_str(at, ["<", "](", "&"][rng.below(3)]);
        }
        text
    }

    fn floor_boundary(text: &str, mut at: usize) -> usize {
        while !text.is_char_boundary(at) {
            at -= 1;
        }
        at
    }

    /// `text` with a few random splices.
    fn edited(rng: &mut Rng, text: &str) -> String {
        let mut text = text.to_owned();
        for _ in 0..1 + rng.below(3) {
            let at = floor_boundary(&text, rng.below(text.len() + 1));
            let end = floor_boundary(&text, (at + rng.below(40)).min(text.len()));
            let end = end.max(at);
            let insert: String = (0..rng.below(5))
                .map(|_| PIECES[rng.below(PIECES.len())])
                .collect();
            text.replace_range(at..end, &insert);
        }
        text
    }

    const FORMATS: [TextFormat; 3] = [TextFormat::Plain, TextFormat::Markdown, TextFormat::Html];

    /// Every recut is the full cut, cut for cut, whatever the edit and
    /// wherever it falls (near the start, inside a long token, near a
    /// scan's limit, at the end).
    #[test]
    fn recuts_match_fresh_cuts() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for round in 0..300 {
            let format = FORMATS[round % 3];
            let mut cache = TokenCache::keeping_every_value();
            let pieces = 600 + rng.below(1500);
            let mut value = text(&mut rng, pieces);
            for _ in 0..8 {
                assert_eq!(
                    cache.tokenize(format, &value),
                    tokenize(format, &value),
                    "round {round}, {format:?}"
                );
                let next = edited(&mut rng, &value);
                // The recut itself, whatever the cache would pick.
                let (prefix, suffix) = shared_ends(value.as_bytes(), next.as_bytes());
                assert_eq!(
                    recut(
                        format,
                        value.as_bytes(),
                        &cut(format, &value),
                        &next,
                        prefix,
                        suffix
                    ),
                    cut(format, &next),
                    "round {round}, {format:?}"
                );
                value = next;
            }
        }
    }

    /// Recuts across the special cases of shared ends: the same value, a
    /// value that only grows or only shrinks at either end, a value with
    /// nothing shared, and edits right at the reuse margin.
    #[test]
    fn recuts_match_at_the_edges() {
        let mut rng = Rng(7);
        for round in 0..60 {
            let format = FORMATS[round % 3];
            let base = text(&mut rng, 2000);
            let near = |at: usize| floor_boundary(&base, at.min(base.len()));
            let variants = [
                base.clone(),
                format!("{base}tail words"),
                format!("head words{base}"),
                base[..near(base.len() / 2)].to_owned(),
                base[near(base.len() / 2)..].to_owned(),
                format!("{}X{}", &base[..near(LOOKAHEAD)], &base[near(LOOKAHEAD)..]),
                format!(
                    "{}<{}",
                    &base[..near(LOOKAHEAD + 1)],
                    &base[near(LOOKAHEAD + 1)..]
                ),
                format!(
                    "{}\n{}",
                    &base[..near(base.len() - 3)],
                    &base[near(base.len() - 3)..]
                ),
                "x".repeat(KEPT_MIN_BYTES) + &base,
            ];
            for variant in &variants {
                let mut cache = TokenCache::keeping_every_value();
                cache.tokenize(format, &base);
                assert_eq!(
                    cache.tokenize(format, variant),
                    tokenize(format, variant),
                    "round {round}, {format:?}"
                );
                let (prefix, suffix) = shared_ends(base.as_bytes(), variant.as_bytes());
                assert_eq!(
                    recut(
                        format,
                        base.as_bytes(),
                        &cut(format, &base),
                        variant,
                        prefix,
                        suffix
                    ),
                    cut(format, variant),
                    "round {round}, {format:?}"
                );
            }
        }
    }

    /// The blockwise compare finds what a byte-by-byte one finds.
    #[test]
    fn shared_ends_match_a_byte_by_byte_compare() {
        let mut rng = Rng(3);
        for _ in 0..2000 {
            let pieces = rng.below(400);
            let a = text(&mut rng, pieces);
            let b = edited(&mut rng, &a);
            let (x, y) = (a.as_bytes(), b.as_bytes());
            let prefix = x.iter().zip(y).take_while(|(p, q)| p == q).count();
            let suffix = x[prefix..]
                .iter()
                .rev()
                .zip(y[prefix..].iter().rev())
                .take_while(|(p, q)| p == q)
                .count();
            assert_eq!(shared_ends(a.as_bytes(), b.as_bytes()), (prefix, suffix));
            assert_eq!(shared_ends(a.as_bytes(), a.as_bytes()), (a.len(), 0));
        }
    }

    /// The cache stays within its bounds, and an evicted value is cut afresh.
    #[test]
    fn the_cache_is_bounded() {
        let mut rng = Rng(11);
        let mut cache = TokenCache::new();
        for _ in 0..20 {
            let value = text(&mut rng, 3000);
            assert_eq!(
                cache.tokenize(TextFormat::Markdown, &value),
                tokenize(TextFormat::Markdown, &value)
            );
            assert!(cache.kept.len() <= KEPT_MAX);
            assert!(cache.bytes <= KEPT_MAX_BYTES);
            assert_eq!(
                cache.bytes,
                cache.kept.iter().map(Kept::bytes).sum::<usize>()
            );
        }
    }
}

// Edge cases from the review of jazz#6629, each pinning a way the cache
// could go wrong that the tests above miss:
// - `formats_do_not_mix`: the closest-value search must keep to one format;
// - `suffix_start_cut_needs_the_byte_before`: a cut exactly at the shared
//   suffix's start is not yet the kept value's (the byte before differs);
// - `recut_resumes_at_a_line_start`: re-cutting resumes with the line-start
//   flag (Markdown `1. ` list markers);
// - `tag_scan_at_its_limit`: `LOOKAHEAD` covers the tag and link scan;
// - `unicode_edges`: CRLF, combining marks, ZWJ, flags and scripts without
//   spaces at the edit.

#[cfg(test)]
mod cache_edges {
    use super::*;

    fn filler(n: usize) -> String {
        let mut s = String::new();
        while s.len() < n {
            s.push_str("lorem ipsum dolor ");
        }
        s
    }

    #[test]
    fn formats_do_not_mix() {
        let v = "a **b** <p>x</p> &amp; 1. y\n](http://q) ".repeat(200);
        for (first, second) in [
            (TextFormat::Plain, TextFormat::Markdown),
            (TextFormat::Plain, TextFormat::Html),
            (TextFormat::Html, TextFormat::Markdown),
        ] {
            let mut cache = TokenCache::keeping_every_value();
            cache.tokenize(first, &v);
            let edited = format!("{}X{}", &v[..v.len() - 5], &v[v.len() - 5..]);
            assert_eq!(cache.tokenize(second, &edited), tokenize(second, &edited));
            assert_eq!(cache.tokenize(second, &v), tokenize(second, &v));
        }
    }

    #[test]
    fn recut_resumes_at_a_line_start() {
        let base = "1. ab\n".repeat(800);
        for shift in 0..12 {
            let at = 3000 + shift;
            let edited = format!("{}Q{}", &base[..at], &base[at..]);
            let mut cache = TokenCache::keeping_every_value();
            cache.tokenize(TextFormat::Markdown, &base);
            assert_eq!(
                cache.tokenize(TextFormat::Markdown, &edited),
                tokenize(TextFormat::Markdown, &edited),
                "shift {shift}"
            );
        }
    }

    #[test]
    fn suffix_start_cut_needs_the_byte_before() {
        let a = filler(3000);
        let b = filler(3000);
        let old = format!("{a}\n1. ab{b}");
        let new = format!("{a},1. ab{b}");
        let mut cache = TokenCache::keeping_every_value();
        cache.tokenize(TextFormat::Markdown, &old);
        assert_eq!(
            cache.tokenize(TextFormat::Markdown, &new),
            tokenize(TextFormat::Markdown, &new)
        );
    }

    /// Unicode edges: CRLF, combining marks, ZWJ chains, flags straddling the edit.
    #[test]
    fn unicode_edges() {
        let unit = "e\u{301}\r\n👩\u{200d}👩\u{200d}👧 🇩🇪🇫🇷🇮🇹 नमस्ते กินข้าว 日本語 ";
        let base = unit.repeat(120);
        for fmt in [TextFormat::Plain, TextFormat::Markdown, TextFormat::Html] {
            for at in (2000..2200).filter(|&i| base.is_char_boundary(i)) {
                for ins in ["", "\u{301}", "\u{200d}", "🇫", "\n", "\r"] {
                    let edited = format!("{}{}{}", &base[..at], ins, &base[at..]);
                    let mut cache = TokenCache::keeping_every_value();
                    cache.tokenize(fmt, &base);
                    assert_eq!(
                        cache.tokenize(fmt, &edited),
                        tokenize(fmt, &edited),
                        "{fmt:?} {at} {ins:?}"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod cache_margin {
    use super::*;

    /// An unclosed `<` / `](` whose closing `>` / `)` is typed 400..520 bytes
    /// after it: pins LOOKAHEAD at or above the real scan bound.
    #[test]
    fn tag_scan_at_its_limit() {
        for fmt in [TextFormat::Html, TextFormat::Markdown] {
            let (open, close) = if fmt == TextFormat::Html {
                ("<", ">")
            } else {
                ("](", ")")
            };
            let base = format!(
                "{}{}{}{}",
                "w ".repeat(1500),
                open,
                "a".repeat(2000),
                " z".repeat(1500)
            );
            let s = 3000;
            for d in 400..520 {
                let edited = format!("{}{}{}", &base[..s + d], close, &base[s + d..]);
                let mut cache = TokenCache::keeping_every_value();
                cache.tokenize(fmt, &base);
                assert_eq!(
                    cache.tokenize(fmt, &edited),
                    tokenize(fmt, &edited),
                    "{fmt:?} {d}"
                );
            }
        }
    }
}
