//! The `jazz-text` merge conformance corpus and its generator.
//!
//! Every artifact that merges text (native on each OS, NAPI, WASM in Node and
//! browsers, `jazz-ffi` on iOS and Android) must reproduce
//! `crates/jazz-text/fixtures/text_merge_vectors_v<MERGE_FN>.json` byte for
//! byte. The file is written by [`generate`] and frozen per merge-function
//! version: a code change that alters any vector's result is a new
//! `MERGE_FN`, with a new corpus beside the old one, never a regenerated one.
//!
//! [`random_case`] also drives the native-versus-WASM differential fuzz
//! (`text-merge-fuzz`): its edit scripts come from a seeded integer PRNG, so
//! the same seed yields the same cases on every target.

use jazz_text::{MERGE_FN, MERGE_WORK_BUDGET, TextFormat};
use serde::{Deserialize, Serialize};

/// Each version's committed corpus, by SHA-256 of the file's bytes. Written
/// once, when the version's corpus is introduced, and never changed: a merge
/// change plus a regenerated corpus fails [`check_frozen`], not only review
/// of the fixture diff.
pub const FROZEN: &[(u32, &str)] = &[(
    1,
    "825f265266f58c4029421869d569edcaa9a25304c47df2a64a189d2113264e74",
)];

/// Whether `text` is version `merge_fn`'s committed corpus, byte for byte.
pub fn check_frozen(merge_fn: u32, text: &str) -> Result<(), String> {
    let pinned = FROZEN
        .iter()
        .find(|(version, _)| *version == merge_fn)
        .ok_or_else(|| format!("merge_fn {merge_fn} has no pinned corpus hash"))?;
    let digest = sha256_hex(text.as_bytes());
    if digest != pinned.1 {
        return Err(format!(
            "text_merge_vectors_v{merge_fn}.json changed (sha256 {digest}, pinned {}): \
             a version's corpus is frozen; a change to its results is a new MERGE_FN",
            pinned.1
        ));
    }
    Ok(())
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The corpus file's `format` tag.
pub const CORPUS_FORMAT: &str = "jazz-text-merge-vectors-v1";

/// The corpus file for [`MERGE_FN`], relative to the `jazz-text` crate.
pub fn corpus_path() -> String {
    format!("fixtures/text_merge_vectors_v{MERGE_FN}.json")
}

/// A conformance corpus: one merge-function version's vectors.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Corpus {
    pub format: String,
    /// The merge-function version every vector runs under.
    pub merge_fn: u32,
    /// The budget of vectors that name none.
    pub default_budget: u64,
    pub vectors: Vec<Vector>,
}

/// `merge(merge_fn, format, base, held, sent, budget) == result`, where a
/// `null` result means the merge ran past its budget (Core then keeps `sent`
/// as sent and reports the fallback).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Vector {
    pub name: String,
    /// `plain`, `markdown` or `html`.
    pub format: String,
    pub base: String,
    pub held: String,
    pub sent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<u64>,
    pub result: Option<String>,
}

pub fn format_name(format: TextFormat) -> &'static str {
    match format {
        TextFormat::Plain => "plain",
        TextFormat::Markdown => "markdown",
        TextFormat::Html => "html",
    }
}

pub fn parse_format(name: &str) -> Option<TextFormat> {
    match name {
        "plain" => Some(TextFormat::Plain),
        "markdown" => Some(TextFormat::Markdown),
        "html" => Some(TextFormat::Html),
        _ => None,
    }
}

impl Vector {
    /// This vector's merge on this build: `Ok(result)`, or `Err` with what
    /// is wrong with the vector itself.
    pub fn run(&self, merge_fn: u32, default_budget: u64) -> Result<Option<String>, String> {
        let format = parse_format(&self.format)
            .ok_or_else(|| format!("unknown format `{}`", self.format))?;
        jazz_text::merge(
            merge_fn,
            format,
            &self.base,
            &self.held,
            &self.sent,
            self.budget.unwrap_or(default_budget),
        )
        .map_err(|error| error.to_string())
    }
}

/// A vector this build merges differently.
#[derive(Debug)]
pub struct Mismatch {
    pub name: String,
    pub expected: Option<String>,
    pub got: Result<Option<String>, String>,
}

/// The vectors of `corpus` this build merges differently.
pub fn check(corpus: &Corpus) -> Vec<Mismatch> {
    corpus
        .vectors
        .iter()
        .filter_map(|vector| {
            let got = vector.run(corpus.merge_fn, corpus.default_budget);
            (got.as_ref() != Ok(&vector.result)).then(|| Mismatch {
                name: vector.name.clone(),
                expected: vector.result.clone(),
                got,
            })
        })
        .collect()
}

/// A small, fixed PRNG (xorshift64*): integer only, the same sequence on
/// every target.
#[derive(Clone, Debug)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        // Never zero, and seeds that differ in one bit start far apart.
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Uniform in `0..n` (`n > 0`), by u64 arithmetic only.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }

    pub fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// Words of many scripts, including the adversarial ones: combining marks,
/// ZWJ sequences, skin tones, flags, keycaps, tag sequences, RTL text and
/// marks, Thai, viramas, CJK, astral-plane letters, NULs and BOMs.
pub const WORDS: &[&str] = &[
    "the",
    "cat",
    "sat",
    "on",
    "mat",
    "quick",
    "brown",
    "fox",
    "jumps",
    "over",
    "lazy",
    "dog",
    "naïve",
    "straße",
    "café",
    "e\u{301}cole",
    "a\u{308}\u{301}",
    "Ἀθῆναι",
    "Москва",
    "ʻōlelo",
    "don’t",
    "co-op",
    "1",
    "42",
    "3.14",
    "2026",
    "x1",
    "AB0",
    "東京",
    "日本語",
    "한국어",
    "ภาษาไทย",
    "เด็ก",
    "ລາວ",
    "ကမ္ဘာ",
    "ខ្មែរ",
    "क्षत्रिय",
    "हिन्दी",
    "বাংলা",
    "தமிழ்",
    "مرحبا",
    "سلام",
    "שָׁלוֹם",
    "עברית",
    "👍",
    "👍🏽",
    "👨\u{200d}👩\u{200d}👧\u{200d}👦",
    "🧑🏿\u{200d}🚀",
    "🇫🇷",
    "🇩🇪🇯🇵",
    "1\u{fe0f}\u{20e3}",
    "🏴\u{e0067}\u{e0062}\u{e0073}\u{e0063}\u{e0074}\u{e007f}",
    "❤\u{fe0f}",
    "𝒜𝓁𝓅𝒽𝒶",
    "𠜎𠜱",
    "𐐷",
    "\u{200f}",
    "\u{200e}",
    "\u{202e}abc\u{202c}",
    "\u{0}",
    "a\u{0}b",
    "\u{feff}",
    "\u{200d}",
    "\u{301}",
    "\u{fe0f}",
];

/// Separators, including the Unicode spaces and line breaks.
pub const SPACES: &[&str] = &[
    " ", " ", " ", " ", "\n", "\n\n", "\t", ", ", ". ", "; ", "! ", "? ", "\u{a0}", "\u{3000}",
    "\u{2028}", "\u{2029}", "\u{85}", "\u{180e}", "\u{200b}", "\r\n",
];

/// Markdown tokens, well formed and not: delimiter runs, list markers,
/// headings, links, images and unclosed `](`.
pub const MARKDOWN: &[&str] = &[
    "**",
    "*",
    "_",
    "__",
    "~~",
    "`",
    "```",
    "# ",
    "## ",
    "- ",
    "+ ",
    "1. ",
    "2) ",
    "10. ",
    "> ",
    "|",
    "---",
    "===",
    "[",
    "]",
    "](",
    "[link](http://example.com/a)",
    "![alt](img.png)",
    "![",
    "](unclosed",
    "[x](http://a.io/(b))",
    "\\*",
    "<b>",
];

/// HTML tags and entities, well formed and not: unclosed `<` and `&`,
/// comments, void and self-closing elements, attributes holding `>`.
pub const HTML: &[&str] = &[
    "<p>",
    "</p>",
    "<b>",
    "</b>",
    "<i>",
    "</i>",
    "<em>",
    "</em>",
    "<li>",
    "</li>",
    "<ul>",
    "</ul>",
    "<br>",
    "<br/>",
    "<hr>",
    "<img src=\"a.png\" />",
    "<a href=\"https://x.io\">",
    "</a>",
    "<span class=\"x\">",
    "</span>",
    "<!-- note -->",
    "<!DOCTYPE html>",
    "&amp;",
    "&lt;",
    "&gt;",
    "&nbsp;",
    "&#x1F600;",
    "&#38;",
    "&",
    "<",
    ">",
    "&amp",
    "<b",
    "</",
    "<div data-x=\"a>b\">",
    "</div>",
    "<P>",
    "</P>",
];

/// A random value of `tokens` tokens in `format`.
pub fn random_text(rng: &mut Rng, format: TextFormat, tokens: u64) -> String {
    let mut out = String::new();
    for _ in 0..tokens {
        let roll = rng.below(100);
        let piece = match format {
            TextFormat::Markdown if roll < 20 => rng.pick(MARKDOWN),
            TextFormat::Html if roll < 25 => rng.pick(HTML),
            _ if roll < 65 => rng.pick(WORDS),
            _ => rng.pick(SPACES),
        };
        out.push_str(piece);
    }
    out
}

/// Byte offsets of the char boundaries of `text`, both ends included.
fn boundaries(text: &str) -> Vec<usize> {
    text.char_indices()
        .map(|(at, _)| at)
        .chain([text.len()])
        .collect()
}

/// `text` after `edits` random edits of the kinds people make: typing a
/// word or a character, deleting a span, replacing one, typing into a word,
/// and moving a block. Offsets are char boundaries, so edits may split
/// graphemes and tokens, as real cursors and paste do.
pub fn random_edit(rng: &mut Rng, format: TextFormat, text: &str, edits: u64) -> String {
    let mut text = text.to_owned();
    for _ in 0..edits {
        let cuts = boundaries(&text);
        let at = *rng.pick(&cuts);
        let span_end = |rng: &mut Rng| {
            let later: Vec<usize> = cuts.iter().copied().filter(|&c| c >= at).take(40).collect();
            *rng.pick(&later)
        };
        match rng.below(7) {
            0 | 1 => {
                let count = 1 + rng.below(4);
                let insert = random_text(rng, format, count);
                text.insert_str(at, &insert);
            }
            2 => {
                let end = span_end(rng);
                text.replace_range(at..end, "");
            }
            3 => {
                let end = span_end(rng);
                let count = 1 + rng.below(3);
                let insert = random_text(rng, format, count);
                text.replace_range(at..end, &insert);
            }
            4 => {
                // Type one character (keystroke-sized).
                let c = *rng.pick(&["a", "e", "z", "1", " ", "é", "😀", "\u{301}", "ก", "<", "*"]);
                text.insert_str(at, c);
            }
            5 => {
                // Delete one character.
                if let Some(&end) = cuts.iter().find(|&&c| c > at) {
                    text.replace_range(at..end, "");
                }
            }
            _ => {
                // Move a block of whole tokens' worth of text elsewhere.
                let end = span_end(rng);
                if end > at {
                    let block = text[at..end].to_owned();
                    text.replace_range(at..end, "");
                    let cuts = boundaries(&text);
                    let to = *rng.pick(&cuts);
                    text.insert_str(to, &block);
                }
            }
        }
    }
    text
}

/// A random three-way case: a base and two sides edited from it.
pub fn random_case(
    rng: &mut Rng,
    format: TextFormat,
    max_tokens: u64,
    max_edits: u64,
) -> (String, String, String) {
    let base = if rng.chance(5) {
        String::new() // a NULL base merges as ""
    } else {
        let count = 1 + rng.below(max_tokens);
        random_text(rng, format, count)
    };
    let edits = rng.below(max_edits + 1);
    let held = random_edit(rng, format, &base, edits);
    let edits = rng.below(max_edits + 1);
    let sent = random_edit(rng, format, &base, edits);
    (base, held, sent)
}

/// The least budget under which `(base, held, sent)` merges, if it merges
/// within [`MERGE_WORK_BUDGET`].
pub fn least_budget(format: TextFormat, base: &str, held: &str, sent: &str) -> Option<u64> {
    let merges = |budget| {
        jazz_text::merge(MERGE_FN, format, base, held, sent, budget)
            .expect("current version")
            .is_some()
    };
    if !merges(MERGE_WORK_BUDGET) {
        return None;
    }
    let (mut low, mut high) = (0u64, MERGE_WORK_BUDGET);
    // Invariant: merges(high); low is untested or fails.
    if merges(0) {
        return Some(0);
    }
    while high - low > 1 {
        let mid = low + (high - low) / 2;
        if merges(mid) { high = mid } else { low = mid }
    }
    Some(high)
}

const FORMATS: [TextFormat; 3] = [TextFormat::Plain, TextFormat::Markdown, TextFormat::Html];

/// The corpus for [`MERGE_FN`], computed by this build. Committed once per
/// version; `cargo run -p jazz-text-conformance --bin text-merge-corpus --
/// check` holds every later build to it.
pub fn generate() -> Corpus {
    let mut vectors = Vec::new();
    let mut push = |name: String,
                    format: TextFormat,
                    base: &str,
                    held: &str,
                    sent: &str,
                    budget: Option<u64>| {
        let result = jazz_text::merge(
            MERGE_FN,
            format,
            base,
            held,
            sent,
            budget.unwrap_or(MERGE_WORK_BUDGET),
        )
        .expect("current version");
        vectors.push(Vector {
            name,
            format: format_name(format).to_owned(),
            base: base.to_owned(),
            held: held.to_owned(),
            sent: sent.to_owned(),
            budget,
            result,
        });
    };

    // Hand-written: the rules of SPEC 4 §4.3 and the tokens of each format.
    let fixed: &[(&str, TextFormat, &str, &str, &str)] = &[
        (
            "disjoint edits",
            TextFormat::Plain,
            "The cat sat.",
            "The black cat sat.",
            "The cat slept.",
        ),
        (
            "inserts at one point, held first",
            TextFormat::Plain,
            "Hi",
            "Hi!",
            "Hi?",
        ),
        (
            "typing into one word",
            TextFormat::Plain,
            "banana",
            "banXana",
            "banaYna",
        ),
        (
            "typing at one spot",
            TextFormat::Plain,
            "cat",
            "cart",
            "cast",
        ),
        (
            "overlapping replacements, sent wins",
            TextFormat::Plain,
            "a b c d",
            "a X Y d",
            "a P Q d",
        ),
        (
            "identical change once",
            TextFormat::Plain,
            "one two",
            "one three",
            "one three",
        ),
        ("held is base", TextFormat::Plain, "same", "same", "changed"),
        ("sent is base", TextFormat::Plain, "same", "changed", "same"),
        ("both equal", TextFormat::Plain, "x", "y", "y"),
        ("all empty", TextFormat::Plain, "", "", ""),
        (
            "null base as empty",
            TextFormat::Plain,
            "",
            "held text",
            "sent text",
        ),
        (
            "trailing newline stays last",
            TextFormat::Plain,
            "line",
            "line\n",
            "line more",
        ),
        (
            "NUL characters",
            TextFormat::Plain,
            "a\u{0}b\u{0}c",
            "a\u{0}X\u{0}b\u{0}c",
            "a\u{0}b\u{0}c\u{0}Y",
        ),
        (
            "only NULs",
            TextFormat::Plain,
            "\u{0}\u{0}",
            "\u{0}\u{0}\u{0}",
            "\u{0}",
        ),
        (
            "combining marks kept whole",
            TextFormat::Plain,
            "cafe\u{301} noir",
            "cafe\u{301}s noir",
            "cafe\u{301} blanc",
        ),
        (
            "ZWJ family kept whole",
            TextFormat::Plain,
            "a 👨\u{200d}👩\u{200d}👧 b",
            "a 👨\u{200d}👩\u{200d}👧\u{200d}👦 b",
            "a 👨\u{200d}👩\u{200d}👧 c",
        ),
        (
            "skin tone kept whole",
            TextFormat::Plain,
            "ok 👍 go",
            "ok 👍🏽 go",
            "ok 👍 stop",
        ),
        ("flags pair", TextFormat::Plain, "🇫🇷🇩🇪", "🇫🇷🇯🇵🇩🇪", "🇫🇷🇩🇪🇺🇸"),
        (
            "RTL text",
            TextFormat::Plain,
            "مرحبا بالعالم",
            "مرحبا جدا بالعالم",
            "مرحبا بالعالم!",
        ),
        (
            "RTL override marks",
            TextFormat::Plain,
            "a\u{202e}bc\u{202c}d",
            "a\u{202e}bXc\u{202c}d",
            "a\u{202e}bc\u{202c}dY",
        ),
        (
            "Thai, no spaces",
            TextFormat::Plain,
            "ภาษาไทยง่าย",
            "ภาษาไทยไม่ง่าย",
            "ภาษาลาวง่าย",
        ),
        (
            "virama script word merges whole",
            TextFormat::Plain,
            "क्षत्रिय",
            "क्षत्रियो",
            "अक्षत्रिय",
        ),
        (
            "CJK per character",
            TextFormat::Plain,
            "東京都",
            "東京都庁",
            "新東京都",
        ),
        (
            "astral letters",
            TextFormat::Plain,
            "𝒜𝓁𝓅𝒽𝒶 𐐷",
            "𝒜𝓁𝓅𝒽𝒶𝒶 𐐷",
            "𝒜𝓁𝓅𝒽𝒶 𐐷𐐷",
        ),
        (
            "Unicode spaces",
            TextFormat::Plain,
            "a\u{3000}b\u{a0}c",
            "a\u{3000}X\u{a0}c",
            "a\u{3000}b\u{a0}c\u{2028}",
        ),
        (
            "end whitespace, every White_Space char",
            TextFormat::Plain,
            "end",
            "end\u{85}\u{a0}\u{1680}\u{2000}\u{200a}\u{2028}\u{2029}\u{202f}\u{205f}\u{3000}",
            "the end",
        ),
        (
            "end non-whitespace lookalikes",
            TextFormat::Plain,
            "end",
            "end\u{180e}\u{200b}\u{feff}",
            "the end",
        ),
        (
            "markdown delimiters",
            TextFormat::Markdown,
            "some **bold** text",
            "some **very bold** text",
            "some __bold__ text",
        ),
        (
            "markdown list renumbered",
            TextFormat::Markdown,
            "1. a\n2. b\n3. c",
            "1. a\n2. X\n3. b\n4. c",
            "1. a\n2. b\n3. c\n4. d",
        ),
        (
            "markdown link destination whole",
            TextFormat::Markdown,
            "see [here](http://a.io/x)",
            "see [here](http://a.io/y)",
            "see [there](http://a.io/x)",
        ),
        (
            "markdown unclosed link",
            TextFormat::Markdown,
            "a ](b c",
            "a ](bX c",
            "a ](b cY",
        ),
        (
            "markdown image",
            TextFormat::Markdown,
            "![alt](a.png) t",
            "![alt text](a.png) t",
            "![alt](b.png) t",
        ),
        (
            "html tags and entities",
            TextFormat::Html,
            "<p>a &amp; b</p>",
            "<p>a &amp; b &lt; c</p>",
            "<p><b>a</b> &amp; b</p>",
        ),
        (
            "html unclosed < and &",
            TextFormat::Html,
            "a < b & c",
            "a < bb & c",
            "a < b & cc",
        ),
        (
            "html balance drops unmatched",
            TextFormat::Html,
            "<p>one two</p>",
            "<p>one <b>two</p>",
            "<p>one two three</p>",
        ),
        (
            "html keeps intended open tags",
            TextFormat::Html,
            "<ul><li>a<li>b</ul>",
            "<ul><li>a<li>b<li>c</ul>",
            "<ul><li>A<li>b</ul>",
        ),
        (
            "html attribute with >",
            TextFormat::Html,
            "<div data-x=\"a>b\">t</div>",
            "<div data-x=\"a>b\">tt</div>",
            "<div data-x=\"a>b\">t!</div>",
        ),
        (
            "move carries edit",
            TextFormat::Plain,
            "one two three four. five six seven eight.",
            "five six seven eight. one two three four.",
            "one two THREE four. five six seven eight.",
        ),
    ];
    for &(name, format, base, held, sent) in fixed {
        push(name.to_owned(), format, base, held, sent, None);
    }

    // Values crossing Core's text-merge inline boundary (4 KiB, where a
    // value moves to chunks) and the epoch edit size, with an astral char
    // straddling each.
    for boundary in [3584usize, 4096, 16 * 1024] {
        let mut base = "x".repeat(boundary - 2);
        base.push('𝒜'); // bytes boundary-2 .. boundary+2
        base.push_str(" tail words here");
        let held = format!("{base} held");
        let sent = base.replacen("tail", "TAIL", 1);
        push(
            format!("astral char at byte {boundary}"),
            TextFormat::Plain,
            &base,
            &held,
            &sent,
            None,
        );
    }

    // Random edit scripts in every format.
    let mut rng = Rng::new(MERGE_FN as u64);
    for format in FORMATS {
        for index in 0..300 {
            let (base, held, sent) = random_case(&mut rng, format, 24, 4);
            push(
                format!("random {} {index}", format_name(format)),
                format,
                &base,
                &held,
                &sent,
                None,
            );
        }
    }

    // At exactly the least budget that merges, and one step short of it:
    // every platform must stop at the same step.
    let mut rng = Rng::new(0xB0D6E7 + MERGE_FN as u64);
    let mut budget_cases = 0;
    while budget_cases < 60 {
        let format = FORMATS[(budget_cases % 3) as usize];
        let (base, held, sent) = random_case(&mut rng, format, 60, 6);
        let Some(least) = least_budget(format, &base, &held, &sent) else {
            continue;
        };
        if least == 0 {
            continue;
        }
        let name = format!("budget {} {budget_cases}", format_name(format));
        push(
            format!("{name} exact"),
            format,
            &base,
            &held,
            &sent,
            Some(least),
        );
        push(
            format!("{name} one over"),
            format,
            &base,
            &held,
            &sent,
            Some(least - 1),
        );
        budget_cases += 1;
    }
    // A heavily edited long value (no anchors: digits only), at the least
    // budget: the deepest diffs, where a fallback on stack depth would show.
    let mut rng = Rng::new(0xD16175);
    let digits = |rng: &mut Rng, n: u64| {
        (0..n)
            .map(|_| format!("{} ", rng.below(10)))
            .collect::<String>()
    };
    let (base, held, sent) = (
        digits(&mut rng, 3000),
        digits(&mut rng, 3000),
        digits(&mut rng, 3000),
    );
    if let Some(least) = least_budget(TextFormat::Plain, &base, &held, &sent) {
        push(
            "deep diff exact".into(),
            TextFormat::Plain,
            &base,
            &held,
            &sent,
            Some(least),
        );
        push(
            "deep diff one over".into(),
            TextFormat::Plain,
            &base,
            &held,
            &sent,
            Some(least - 1),
        );
    }

    Corpus {
        format: CORPUS_FORMAT.to_owned(),
        merge_fn: MERGE_FN,
        default_budget: MERGE_WORK_BUDGET,
        vectors,
    }
}

/// The corpus as committed: pretty JSON, one key per line, `\n` at the end.
pub fn to_json(corpus: &Corpus) -> String {
    let mut out = serde_json::to_string_pretty(corpus).expect("serializable");
    out.push('\n');
    out
}

/// 64-bit FNV-1a, for the fuzz driver's per-case digests.
pub fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in bytes {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}
