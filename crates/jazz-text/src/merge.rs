//! Three-way merge of a text-merging string column (SPEC 4 §4.3).
//!
//! A column declared `text`, `markdown` or `html` stores its value as a
//! plain string; writes travel as plain values. Only the authority merges:
//! when the version a write was built on (its base, SPEC 4 §4.6) is not the
//! last to author the column, it merges the base's value, the value it
//! holds and the write's value: each side's changes are diffed against the
//! base and both applied. For a write its merge changed, the authority
//! also keeps the write as sent, a history version flagged
//! as-sent that no read lists, so a later write
//! its writer chained on it merges over what its writer saw.
//!
//! Values are cut into tokens first (words, single whitespace and
//! other characters; for markdown also delimiter runs and link destinations, for
//! HTML also tags and entities), so an edit never splits one. Two sides'
//! changes then combine by these rules, in base order:
//!
//! - a word or number both sides typed into or deleted from (characters
//!   only inserted, or only deleted, at any places, also where the typing
//!   added a space or punctuation) is diffed by character, so typing into
//!   one word at once keeps both sides' letters;
//! - changes to disjoint parts of the base all apply;
//! - an identical change made by both applies once;
//! - inserts at one point apply in seq order, the held value's first;
//! - where the sides overlap and every change in the overlap only inserts
//!   or only deletes, the deletes are unioned and the inserts kept;
//! - otherwise (two replacements of overlapping spans) the incoming write,
//!   which the authority sequences later, wins that span.
//!
//! Each side's diff keeps the most text in place first: word tokens found
//! exactly once on both sides anchor it, heaviest run first (patience
//! diff), so a moved or renumbered block does not pair unrelated words. A
//! block one side deleted and reinserted elsewhere is a move: the other
//! side's changes inside it apply to the moved copy. Whitespace added at
//! the very end stays last, and an HTML merge drops tags it left unmatched.

use crate::TextFormat;
use std::collections::{BTreeMap, HashMap};

/// Past this many edit steps, one search of a diff stops looking for the
/// shortest edit and splits where it got furthest instead: the diff stays
/// a fine-grained (if not minimal) one, and a heavily edited value costs
/// time in proportion to its size times this bound, not its size squared.
const MAX_EDIT_DISTANCE: usize = 256;

/// The merge of `held` and `incoming`, both made from `base`, within
/// [`MERGE_WORK_BUDGET`].
pub fn merge3(format: TextFormat, base: &str, held: &str, incoming: &str) -> String {
    merge3_within(format, base, held, incoming, MERGE_WORK_BUDGET)
}

/// [`merge3`], or `None` past [`MERGE_WORK_BUDGET`]: a caller that stands
/// `incoming` as sent then (as [`merge3`] does) can tell that it did, and
/// that the held side's concurrent edits are not in the result.
pub fn try_merge3(format: TextFormat, base: &str, held: &str, incoming: &str) -> Option<String> {
    try_merge3_within(format, base, held, incoming, MERGE_WORK_BUDGET)
}

/// [`merge3`] within `budget` diff steps: past them the merge stops and
/// `incoming` stands as sent, as for overlapping replacements.
pub fn merge3_within(
    format: TextFormat,
    base: &str,
    held: &str,
    incoming: &str,
    budget: u64,
) -> String {
    try_merge3_within(format, base, held, incoming, budget).unwrap_or_else(|| incoming.to_owned())
}

/// [`try_merge3`] within `budget` diff steps.
pub fn try_merge3_within(
    format: TextFormat,
    base: &str,
    held: &str,
    incoming: &str,
    budget: u64,
) -> Option<String> {
    try_merge3_tokenized(format, base, held, incoming, budget, &mut tokenize)
}

/// [`try_merge3_within`], with each value cut into its tokens by `tokens`,
/// which must cut a value as [`tokenize`] does.
pub(crate) fn try_merge3_tokenized<'a>(
    format: TextFormat,
    base: &'a str,
    held: &'a str,
    incoming: &'a str,
    budget: u64,
    tokens: &mut dyn FnMut(TextFormat, &'a str) -> Vec<&'a str>,
) -> Option<String> {
    if held == base {
        return Some(incoming.to_owned());
    }
    if incoming == base || held == incoming {
        return Some(held.to_owned());
    }
    let mut base_tokens = tokens(format, base);
    let mut held_tokens = tokens(format, held);
    let mut incoming_tokens = tokens(format, incoming);
    let mut work = Work::new(budget);
    let (Ok(mut ours), Ok(mut theirs)) = (
        diff(&base_tokens, &held_tokens, &mut work),
        diff(&base_tokens, &incoming_tokens, &mut work),
    ) else {
        return None;
    };
    // Typing into a word (or deleting from one) edits its characters, not
    // the word: a word both sides typed into is diffed by grapheme on every
    // side, so two people typing into one word both keep what they typed.
    if let Some((base_split, held_split, incoming_split)) = split_typed_words(
        (&base_tokens, &held_tokens, &incoming_tokens),
        (&ours, &theirs),
    ) {
        // Out of budget for the finer diffs, the word-level ones stand,
        // with the work they had left.
        let left = work.left;
        if let (Ok(held_diff), Ok(incoming_diff)) = (
            diff(&base_split, &held_split, &mut work),
            diff(&base_split, &incoming_split, &mut work),
        ) {
            base_tokens = base_split;
            held_tokens = held_split;
            incoming_tokens = incoming_split;
            ours = held_diff;
            theirs = incoming_diff;
        } else {
            work.left = left;
        }
    }
    // A change both made applies once. Hunks of one diff never share a base
    // span (touching ones are coalesced), so each has at most one twin.
    let mine: HashMap<(usize, usize), (usize, usize)> =
        ours.iter().map(|hunk| (hunk.old, hunk.new)).collect();
    theirs.retain(|hunk| {
        mine.get(&hunk.old).is_none_or(|&(start, end)| {
            held_tokens[start..end] != incoming_tokens[hunk.new.0..hunk.new.1]
        })
    });
    // A block one side moved carries the other side's edits inside it to
    // where it went, instead of leaving them where it was.
    let mut changes = Vec::with_capacity(ours.len().saturating_add(theirs.len()));
    let (Ok(held_moves), Ok(incoming_moves)) = (
        moves(&base_tokens, &held_tokens, &ours, &mut work),
        moves(&base_tokens, &incoming_tokens, &theirs, &mut work),
    ) else {
        return None;
    };
    for (held, hunks, tokens, own_moves, other_moves, other_hunks, other_tokens) in [
        (
            true,
            &ours,
            &held_tokens,
            &held_moves,
            &incoming_moves,
            &theirs,
            &incoming_tokens,
        ),
        (
            false,
            &theirs,
            &incoming_tokens,
            &incoming_moves,
            &held_moves,
            &ours,
            &held_tokens,
        ),
    ] {
        for (index, hunk) in hunks.iter().enumerate() {
            if other_moves.iter().any(|moved| moved.carries(hunk, tokens)) {
                continue; // applied inside the moved copy instead
            }
            let mut insert = String::new();
            let mut at = hunk.new.0;
            let mut moves_block = false;
            for moved in own_moves.iter().filter(|moved| moved.hunk == index) {
                moves_block = true;
                insert.extend(tokens[at..moved.at].iter().copied());
                moved.write(&base_tokens, other_hunks, other_tokens, &mut insert);
                at = moved.at + (moved.old.1 - moved.old.0);
            }
            insert.extend(tokens[at..hunk.new.1].iter().copied());
            changes.push(Change {
                old: hunk.old,
                insert,
                held,
                moves_block,
            });
        }
    }
    // Base order; at one point the held value's change first, except that
    // a block moved there goes after text the other side typed there (which
    // belongs to the text it was typed against), and whitespace added at
    // the very end (a trailing newline an editor adds) stays last.
    let end_whitespace = |change: &Change| {
        change.old.0 == base_tokens.len()
            && change.inserts_only()
            && change.insert.chars().all(white_space)
    };
    changes.sort_by_key(|change| {
        (
            change.old.0,
            change.old.1,
            end_whitespace(change),
            change.moves_block,
            !change.held,
        )
    });
    let mut out = String::with_capacity(held.len().max(incoming.len()));
    let mut at = 0; // base tokens consumed
    let mut index = 0;
    while index < changes.len() {
        // The cluster of changes that overlap one another.
        let mut end = index + 1;
        let mut reach = changes[index].old.1;
        while end < changes.len() && changes[end].overlaps(changes[index].old.0, reach) {
            reach = reach.max(changes[end].old.1);
            end += 1;
        }
        let cluster = &changes[index..end];
        let start = cluster[0].old.0;
        out.extend(base_tokens[at..start].iter().copied());
        resolve(&base_tokens, start, reach, cluster, &mut out);
        at = reach;
        index = end;
    }
    out.extend(base_tokens[at..].iter().copied());
    if format == TextFormat::Html {
        out = balance_tags(&out, &[&base_tokens, &held_tokens, &incoming_tokens]);
    }
    Some(out)
}

/// `word` cut into the characters a merge never splits: a character with
/// the marks, joiners and modifiers that complete it, and two regional
/// indicators as one flag, as [`token_len`] keeps them.
fn graphemes(word: &str) -> Vec<&str> {
    let regional = |c: Option<char>| c.is_some_and(|c| ('\u{1F1E6}'..='\u{1F1FF}').contains(&c));
    let mut out = Vec::new();
    let mut at = 0;
    while let Some(c) = word[at..].chars().next() {
        let mut len = c.len_utf8();
        if regional(Some(c)) && regional(word[at + len..].chars().next()) {
            len += 4;
        }
        len += grapheme_tail(&word[at + len..]);
        out.push(&word[at..at + len]);
        at += len;
    }
    out
}

/// Whether [`graphemes`] cuts `word` only between whole characters: every
/// character is from a script whose letters stand alone (Latin, Greek,
/// Cyrillic, Armenian, CJK, kana, Hangul syllables) or is a mark
/// [`grapheme_tail`] keeps. Scripts whose words join letters with spacing
/// vowel signs or viramas (Devanagari, Arabic, Hebrew points, ...) are
/// never cut: a word typed into from both sides there merges whole, as a
/// replaced word does. So does a word holding any other character the
/// tokenizer keeps inside words (an emoji, or `’` in `don’t`): safe, if
/// coarser than cutting it.
fn cuttable(word: &str) -> bool {
    word.chars().all(|c| {
        let n = c as u32;
        n < 0x0483
            || (0x048A..0x0590).contains(&n)
            || (0x1E00..0x2000).contains(&n)
            || (0x3040..0x3100).contains(&n)
            || (0x3400..0x4DC0).contains(&n)
            || (0x4E00..0xA000).contains(&n)
            || (0xAC00..0xD7A4).contains(&n)
            || extends(c)
    })
}

/// A word or number token: word characters (and the marks completing
/// them) alone, so not a list marker such as `1.`.
fn word_token(token: &str) -> bool {
    !token.is_empty() && token.chars().all(|c| word(c) || extends(c))
}

/// A token a word typed into may become: a word, a number, or one
/// character (a typed space or punctuation mark), never a tag, entity,
/// link destination or delimiter run.
fn typable(token: &str) -> bool {
    word_token(token) || graphemes(token).len() == 1
}

/// Whether `new` (one or more tokens, joined) is the word `old` with
/// characters (whole graphemes) only inserted, or only deleted, at any
/// number of places. Both people typing
/// into one word leave it with insertions at several places once their
/// keystrokes have merged (`abcXYZdef` from `XYZ`), and the next keystroke
/// on either side must still merge by character.
fn typed_into(old: &str, new: &str) -> bool {
    // A word or a number: typing digits into a number, or letters around
    // one (`AB0` from `0`), merges by character too. Markers and
    // punctuation never do.
    let typed = |token: &str| token.chars().any(word) && cuttable(token);
    if old == new || !word_token(old) || !typed(old) || !typed(new) {
        return false;
    }
    let (old, new) = (graphemes(old), graphemes(new));
    let (short, long) = if old.len() <= new.len() {
        (&old, &new)
    } else {
        (&new, &old)
    };
    let mut rest = long.iter();
    short
        .iter()
        .all(|grapheme| rest.any(|other| other == grapheme))
}

/// The three token lists with each base word that both sides only typed
/// into cut into graphemes, in all three; `None` when there is no such
/// word. A word one side kept merges the same whole, so only these are cut.
#[allow(clippy::type_complexity)]
fn split_typed_words<'a>(
    (base, held, incoming): (&[&'a str], &[&'a str], &[&'a str]),
    (ours, theirs): (&[Hunk], &[Hunk]),
) -> Option<(Vec<&'a str>, Vec<&'a str>, Vec<&'a str>)> {
    // Base index to the new tokens of each word a side only typed into:
    // one token, or several once the typing added a space or punctuation
    // (`ABCD` to `ABCD E`).
    let typed = |hunks: &[Hunk], new: &[&str]| {
        hunks
            .iter()
            .filter(|hunk| {
                hunk.old.1 == hunk.old.0 + 1
                    && hunk.new.1 > hunk.new.0
                    // Only words, numbers and single characters: a tag, entity,
                    // link destination or delimiter run is never split.
                    && new[hunk.new.0..hunk.new.1].iter().all(|token| typable(token))
                    && typed_into(base[hunk.old.0], &new[hunk.new.0..hunk.new.1].concat())
            })
            .map(|hunk| (hunk.old.0, hunk.new.0..hunk.new.1))
            .collect::<BTreeMap<_, _>>()
    };
    let (in_held, in_incoming) = (typed(ours, held), typed(theirs, incoming));
    let mut cuts = (Vec::new(), Vec::new(), Vec::new());
    for (&index, at_held) in &in_held {
        if let Some(at_incoming) = in_incoming.get(&index) {
            cuts.0.push(index);
            cuts.1.extend(at_held.clone());
            cuts.2.extend(at_incoming.clone());
        }
    }
    if cuts.0.is_empty() {
        return None;
    }
    for list in [&mut cuts.0, &mut cuts.1, &mut cuts.2] {
        list.sort_unstable();
    }
    let cut = |tokens: &[&'a str], at: &[usize]| {
        let mut out = Vec::with_capacity(tokens.len().saturating_add(at.len().saturating_mul(8)));
        for (index, token) in tokens.iter().enumerate() {
            if at.binary_search(&index).is_ok() {
                out.extend(graphemes(token));
            } else {
                out.push(*token);
            }
        }
        out
    };
    Some((
        cut(base, &cuts.0),
        cut(held, &cuts.1),
        cut(incoming, &cuts.2),
    ))
}

/// A block of base tokens `old` that one side deleted there and inserted,
/// unchanged, at new token `at`, inside the insert of its hunk `hunk`.
struct Move {
    old: (usize, usize),
    hunk: usize,
    at: usize,
}

/// The fewest word tokens a block needs to count as moved rather than
/// coincidentally repeated.
const MOVE_MIN_WORDS: usize = 3;

impl Move {
    /// Whether the other side's `hunk` (into `tokens`) lies inside this
    /// block, so it goes with the block. An insert right at one of its
    /// edges goes with it too unless a line break parts them: text typed
    /// onto the end of a moved sentence ends up after it, while a new
    /// paragraph beside a moved one stays where it was written.
    fn carries(&self, hunk: &Hunk, tokens: &[&str]) -> bool {
        let (start, end) = self.old;
        if !(start <= hunk.old.0 && hunk.old.1 <= end) {
            return false;
        }
        if hunk.old.0 != hunk.old.1 || (hunk.old.0 != start && hunk.old.0 != end) {
            return true;
        }
        let inserted = &tokens[hunk.new.0..hunk.new.1];
        let breaks = |token: Option<&&str>| token.is_some_and(|token| token.contains('\n'));
        if hunk.old.0 == end {
            start < end && !breaks(inserted.first())
        } else {
            start < end && !breaks(inserted.last())
        }
    }

    /// The block as the other side left it: base tokens with that side's
    /// hunks inside it applied.
    fn write(&self, base: &[&str], hunks: &[Hunk], tokens: &[&str], out: &mut String) {
        let mut at = self.old.0;
        for hunk in hunks.iter().filter(|hunk| self.carries(hunk, tokens)) {
            out.extend(base[at..hunk.old.0].iter().copied());
            out.extend(tokens[hunk.new.0..hunk.new.1].iter().copied());
            at = hunk.old.1;
        }
        out.extend(base[at..self.old.1].iter().copied());
    }
}

/// The blocks a side's `hunks` (from `base` to `new`) moved: the longest
/// run of a hunk's deleted base tokens that reappears token for token
/// inside another hunk's insert, if it holds [`MOVE_MIN_WORDS`] words.
/// Each comparison of a deleted run with an insert is charged to `work`.
fn moves(
    base: &[&str],
    new: &[&str],
    hunks: &[Hunk],
    work: &mut Work,
) -> Result<Vec<Move>, OverBudget> {
    let mut found = Vec::new();
    // Only inserts holding enough words can hold a moved block.
    let targets: Vec<usize> = hunks
        .iter()
        .enumerate()
        .filter(|(_, other)| {
            new[other.new.0..other.new.1]
                .iter()
                .filter(|token| anchors(token))
                .count()
                >= MOVE_MIN_WORDS
        })
        .map(|(to, _)| to)
        .collect();
    for (from, hunk) in hunks.iter().enumerate() {
        let deleted = &base[hunk.old.0..hunk.old.1];
        if deleted.iter().filter(|token| anchors(token)).count() < MOVE_MIN_WORDS {
            continue;
        }
        let mut best = None;
        for &to in targets.iter().filter(|&&to| to != from) {
            let other = &hunks[to];
            let inserted = &new[other.new.0..other.new.1];
            work.spend((deleted.len() as u64).saturating_mul(inserted.len() as u64))?;
            let Some((start, at, len)) = longest_common_run(deleted, inserted) else {
                continue;
            };
            let candidate = (
                len,
                std::cmp::Reverse(to),
                hunk.old.0 + start,
                other.new.0 + at,
            );
            if best.is_none_or(|best: (usize, std::cmp::Reverse<usize>, usize, usize)| {
                (candidate.0, candidate.1) > (best.0, best.1)
            }) {
                best = Some(candidate);
            }
        }
        let best = best.map(|(len, to, start, at)| (len, to.0, start, at));
        let Some((len, to, start, at)) = best else {
            continue;
        };
        let block = &base[start..start + len];
        if block.iter().filter(|token| anchors(token)).count() < MOVE_MIN_WORDS {
            continue;
        }
        found.push(Move {
            old: (start, start + len),
            hunk: to,
            at,
        });
    }
    found.sort_by_key(|moved| (moved.hunk, moved.at));
    // Two blocks moved into one insert must not overlap there.
    found.dedup_by(|later, earlier| {
        later.hunk == earlier.hunk && later.at < earlier.at + (earlier.old.1 - earlier.old.0)
    });
    Ok(found)
}

/// The most tokens [`longest_common_run`] compares, as the product of the
/// two lengths; past it a move is only found when the whole deleted run
/// reappears.
const MOVE_SEARCH_CELLS: u64 = 4_000_000;

/// The longest run of tokens in both `a` and `b`, as (start in a, start in
/// b, length).
fn longest_common_run(a: &[&str], b: &[&str]) -> Option<(usize, usize, usize)> {
    if (a.len() as u64).saturating_mul(b.len() as u64) > MOVE_SEARCH_CELLS {
        return b
            .windows(a.len())
            .position(|window| window == a)
            .map(|at| (0, at, a.len()));
    }
    let mut row = vec![0u32; b.len() + 1];
    let mut best = (0, 0, 0);
    for (i, token) in a.iter().enumerate() {
        for j in (0..b.len()).rev() {
            row[j + 1] = if b[j] == *token { row[j] + 1 } else { 0 };
            if row[j + 1] as usize > best.2 {
                best = (
                    i + 1 - row[j + 1] as usize,
                    j + 1 - row[j + 1] as usize,
                    row[j + 1] as usize,
                );
            }
        }
    }
    (best.2 > 0).then_some(best)
}

/// HTML elements that never have a closing tag.
const VOID_ELEMENTS: &[&str] = &[
    "area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track",
    "wbr",
];

/// `html` with tags the merge left unmatched removed: a closing tag with no
/// open element of its name, and an opening tag still open when an outer
/// element closes or the value ends. Their content stays. Tags left open on
/// purpose (`<p>` or `<li>` without an end tag, as HTML allows) are kept:
/// of each kind, as many stay unmatched as in the most of `inputs` (the
/// base and both sides). Merges of sides that keep tags paired come through
/// unchanged.
fn balance_tags(html: &str, inputs: &[&[&str]]) -> String {
    let tokens = tokenize(TextFormat::Html, html);
    let unmatched = unmatched_tags(&tokens);
    if unmatched.is_empty() {
        return html.to_owned();
    }
    // Per (name, closing): how many unmatched tags the inputs already had.
    let mut allowed: BTreeMap<(String, bool), usize> = BTreeMap::new();
    for input in inputs {
        let mut counts: BTreeMap<(String, bool), usize> = BTreeMap::new();
        for (_, kind) in unmatched_tags(input) {
            *counts.entry(kind).or_default() += 1;
        }
        for (kind, count) in counts {
            let entry = allowed.entry(kind).or_default();
            *entry = (*entry).max(count);
        }
    }
    let mut drop = vec![false; tokens.len()];
    for (index, kind) in unmatched {
        match allowed.get_mut(&kind) {
            Some(left) if *left > 0 => *left -= 1,
            _ => drop[index] = true,
        }
    }
    if !drop.contains(&true) {
        return html.to_owned();
    }
    tokens
        .iter()
        .zip(drop)
        .filter(|(_, dropped)| !dropped)
        .map(|(token, _)| *token)
        .collect()
}

/// The tags in `tokens` with no partner, in order: each one's index and
/// its (lowercase name, whether it closes).
fn unmatched_tags(tokens: &[&str]) -> Vec<(usize, (String, bool))> {
    let mut unmatched = Vec::new();
    let mut open: Vec<(String, usize)> = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        let Some(inner) = token.strip_prefix('<').and_then(|t| t.strip_suffix('>')) else {
            continue;
        };
        if inner.starts_with('!') || inner.starts_with('?') || inner.ends_with('/') {
            continue;
        }
        let closing = inner.starts_with('/');
        let name: String = inner
            .trim_start_matches('/')
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '-')
            .collect::<String>()
            .to_ascii_lowercase();
        if name.is_empty() || VOID_ELEMENTS.contains(&name.as_str()) {
            continue;
        }
        if !closing {
            open.push((name, index));
        } else if let Some(depth) = open.iter().rposition(|(open_name, _)| *open_name == name) {
            for (name, at) in open.drain(depth + 1..) {
                unmatched.push((at, (name, false)));
            }
            open.pop();
        } else {
            unmatched.push((index, (name, true)));
        }
    }
    unmatched.extend(open.into_iter().map(|(name, at)| (at, (name, false))));
    unmatched.sort_by_key(|(at, _)| *at);
    unmatched
}

/// One side's replacement of base tokens `old` by `insert`.
struct Change {
    old: (usize, usize),
    insert: String,
    held: bool,
    /// The insert holds a block moved from elsewhere.
    moves_block: bool,
}

impl Change {
    /// Whether this change, which starts no earlier, joins a cluster over
    /// base span `start..end`: it starts inside the span, or is an insert
    /// strictly inside it or at the same point as a cluster of inserts. A
    /// change that only touches the span's end does not, nor does a span
    /// starting where a cluster of inserts sits.
    fn overlaps(&self, start: usize, end: usize) -> bool {
        if self.inserts_only() {
            (start < self.old.0 && self.old.0 < end) || (start == end && self.old.0 == start)
        } else {
            self.old.0 < end
        }
    }

    fn deletes_only(&self) -> bool {
        self.insert.is_empty()
    }

    fn inserts_only(&self) -> bool {
        self.old.0 == self.old.1
    }
}

/// Write the merge of base tokens `start..end` under `cluster`'s changes.
fn resolve(base: &[&str], start: usize, end: usize, cluster: &[Change], out: &mut String) {
    let one_side = cluster.iter().all(|c| c.held) || cluster.iter().all(|c| !c.held);
    let unions = cluster
        .iter()
        .all(|change| change.deletes_only() || change.inserts_only());
    // A side that only inserts replaces nothing: the other side's
    // replacements and its inserts all apply.
    let inserts_beside = cluster.iter().filter(|c| c.held).all(Change::inserts_only)
        || cluster.iter().filter(|c| !c.held).all(Change::inserts_only);
    if one_side || unions || inserts_beside {
        // Deletes unioned, inserts kept in base order (held first).
        let mut deleted = vec![false; end - start];
        for change in cluster {
            deleted[change.old.0 - start..change.old.1 - start].fill(true);
        }
        let mut inserts = cluster.iter().peekable();
        for (offset, token) in base[start..end].iter().enumerate() {
            while let Some(change) = inserts.next_if(|c| c.old.0 <= start + offset) {
                out.push_str(&change.insert);
            }
            if !deleted[offset] {
                out.push_str(token);
            }
        }
        for change in inserts {
            out.push_str(&change.insert);
        }
        return;
    }
    // Overlapping replacements: the incoming write's version of the span.
    let mut at = start;
    for change in cluster.iter().filter(|c| !c.held) {
        out.extend(base[at..change.old.0].iter().copied());
        out.push_str(&change.insert);
        at = change.old.1;
    }
    out.extend(base[at..end].iter().copied());
}

/// A diff hunk: base tokens `old` replaced by new tokens `new`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Hunk {
    old: (usize, usize),
    new: (usize, usize),
}

/// The diff work one merge may spend (see [`Work`]), well under a second
/// on a current server: a 1 MB value with 10,000 scattered edits a side
/// takes about a fifth of it. Past it the merge stops and the write's value
/// stands as sent (SPEC 4 §4.3). Fixed, so every authority decides alike.
pub const MERGE_WORK_BUDGET: u64 = 100_000_000;

/// The diff work left to a merge, counted in search steps: each diagonal
/// a Myers search visits and each token a snake slides over.
pub(crate) struct Work {
    left: u64,
}

impl Work {
    pub(crate) fn new(budget: u64) -> Self {
        Work { left: budget }
    }

    fn spend(&mut self, steps: u64) -> Result<(), OverBudget> {
        self.left = self.left.checked_sub(steps).ok_or(OverBudget)?;
        Ok(())
    }
}

/// A diff ran out of [`Work`].
#[derive(Debug)]
pub(crate) struct OverBudget;

/// The hunks that turn `old` into `new` (Myers, linear space), coalesced.
fn diff(old: &[&str], new: &[&str], work: &mut Work) -> Result<Vec<Hunk>, OverBudget> {
    // The tokens both share at the start and the end are no hunk's:
    // [`diff_anchored`] strips them first, by id, so tokens it never looks
    // at past that are not interned. On a large value with a few edits
    // that is nearly all of them. The hunks are the same, shifted by the
    // shared prefix, and so is the work spent (it is counted after the
    // strip).
    let prefix = old.iter().zip(new).take_while(|(x, y)| x == y).count();
    let suffix = old[prefix..]
        .iter()
        .rev()
        .zip(new[prefix..].iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let (old, new) = (
        &old[prefix..old.len() - suffix],
        &new[prefix..new.len() - suffix],
    );
    // Tokens as small ids, so comparisons are integer compares.
    // An anchoring token weighs its length; others cannot anchor.
    let mut ids: HashMap<&str, u32> = HashMap::new();
    let mut weights: Vec<u64> = Vec::new();
    let mut a = Vec::with_capacity(old.len());
    let mut b = Vec::with_capacity(new.len());
    for (tokens, out) in [(old, &mut a), (new, &mut b)] {
        for token in tokens {
            let id = *ids.entry(token).or_insert_with(|| {
                weights.push(if anchors(token) {
                    token.chars().count() as u64
                } else {
                    0
                });
                (weights.len() - 1) as u32
            });
            out.push(id);
        }
    }
    let mut hunks = Vec::new();
    diff_anchored(
        &a,
        &b,
        (0, a.len()),
        (0, b.len()),
        &weights,
        &mut hunks,
        work,
        0,
    )?;
    // Coalesce touching hunks, back in the whole sequences' positions.
    let mut out: Vec<Hunk> = Vec::with_capacity(hunks.len());
    for hunk in hunks {
        let hunk = Hunk {
            old: (hunk.old.0 + prefix, hunk.old.1 + prefix),
            new: (hunk.new.0 + prefix, hunk.new.1 + prefix),
        };
        match out.last_mut() {
            Some(last) if last.old.1 == hunk.old.0 && last.new.1 == hunk.new.0 => {
                last.old.1 = hunk.old.1;
                last.new.1 = hunk.new.1;
            }
            _ => out.push(hunk),
        }
    }
    Ok(out)
}

/// [`diff`] as it was before it skipped the shared ends: every token
/// interned. The tests check the two agree, hunk for hunk and in the work
/// they spend.
#[cfg(test)]
fn diff_interning_every_token(
    old: &[&str],
    new: &[&str],
    work: &mut Work,
) -> Result<Vec<Hunk>, OverBudget> {
    // Tokens as small ids, so comparisons are integer compares.
    // An anchoring token weighs its length; others cannot anchor.
    let mut ids: HashMap<&str, u32> = HashMap::new();
    let mut weights: Vec<u64> = Vec::new();
    let mut a = Vec::with_capacity(old.len());
    let mut b = Vec::with_capacity(new.len());
    for (tokens, out) in [(old, &mut a), (new, &mut b)] {
        for token in tokens {
            let id = *ids.entry(token).or_insert_with(|| {
                weights.push(if anchors(token) {
                    token.chars().count() as u64
                } else {
                    0
                });
                (weights.len() - 1) as u32
            });
            out.push(id);
        }
    }
    let mut hunks = Vec::new();
    diff_anchored(
        &a,
        &b,
        (0, a.len()),
        (0, b.len()),
        &weights,
        &mut hunks,
        work,
        0,
    )?;
    // Coalesce touching hunks.
    let mut out: Vec<Hunk> = Vec::with_capacity(hunks.len());
    for hunk in hunks {
        match out.last_mut() {
            Some(last) if last.old.1 == hunk.old.0 && last.new.1 == hunk.new.0 => {
                last.old.1 = hunk.old.1;
                last.new.1 = hunk.new.1;
            }
            _ => out.push(hunk),
        }
    }
    Ok(out)
}

/// Whether a token can anchor a diff: it holds a letter, so it is a word
/// rather than a number, marker or piece of punctuation that repeats by
/// nature (list numbers, `**`, `</li>`).
fn anchors(token: &str) -> bool {
    token.chars().any(|c| word(c) && !c.is_ascii_digit())
}

/// The diff of `a[a0..a1]` into `b[b0..b1]`, anchored first on the word
/// tokens that occur exactly once on each side (patience diff): the longest
/// run of them in the same order on both sides is kept, and the gaps
/// between are diffed the same way, down to [`diff_range`] where no anchor
/// is left. A moved or renumbered block then keeps its words matched
/// instead of a minimal edit pairing unrelated text. Past
/// [`MAX_ANCHOR_DEPTH`] nested gaps, a gap is diffed by [`diff_range`]
/// alone, so the recursion stays shallow.
#[allow(clippy::too_many_arguments)]
fn diff_anchored(
    a: &[u32],
    b: &[u32],
    (mut a0, mut a1): (usize, usize),
    (mut b0, mut b1): (usize, usize),
    weights: &[u64],
    out: &mut Vec<Hunk>,
    work: &mut Work,
    depth: usize,
) -> Result<(), OverBudget> {
    while a0 < a1 && b0 < b1 && a[a0] == b[b0] {
        a0 += 1;
        b0 += 1;
    }
    while a0 < a1 && b0 < b1 && a[a1 - 1] == b[b1 - 1] {
        a1 -= 1;
        b1 -= 1;
    }
    if a0 == a1 || b0 == b1 || depth >= MAX_ANCHOR_DEPTH {
        return diff_range(a, b, a0, a1, b0, b1, out, work);
    }
    work.spend((a1 - a0) as u64 + (b1 - b0) as u64)?;
    // Per anchoring token: (count in a, position in a, count in b, position in b).
    let mut seen: HashMap<u32, (u32, usize, u32, usize)> = HashMap::new();
    for (at, &id) in a.iter().enumerate().take(a1).skip(a0) {
        if weights[id as usize] > 0 {
            let entry = seen.entry(id).or_insert((0, 0, 0, 0));
            entry.0 += 1;
            entry.1 = at;
        }
    }
    for (at, &id) in b.iter().enumerate().take(b1).skip(b0) {
        if let Some(entry) = seen.get_mut(&id) {
            entry.2 += 1;
            entry.3 = at;
        }
    }
    // In `a`'s order, not the map's: no hash order reaches the result.
    let mut pairs: Vec<(usize, usize)> = a[a0..a1]
        .iter()
        .filter_map(|id| match seen.get(id) {
            Some(&(1, at_a, 1, at_b)) => Some((at_b, at_a)),
            _ => None,
        })
        .collect();
    if pairs.is_empty() {
        return diff_range(a, b, a0, a1, b0, b1, out, work);
    }
    pairs.sort_unstable();
    let kept = heaviest_increasing(&pairs, |(_, at_a)| weights[a[at_a] as usize]);
    let (mut from_a, mut from_b) = (a0, b0);
    for (at_b, at_a) in kept {
        diff_anchored(
            a,
            b,
            (from_a, at_a),
            (from_b, at_b),
            weights,
            out,
            work,
            depth + 1,
        )?;
        from_a = at_a + 1;
        from_b = at_b + 1;
    }
    diff_anchored(
        a,
        b,
        (from_a, a1),
        (from_b, b1),
        weights,
        out,
        work,
        depth + 1,
    )
}

/// How many gaps deep [`diff_anchored`] looks for anchors again.
const MAX_ANCHOR_DEPTH: usize = 32;

/// The heaviest run of `pairs` (sorted by their first element, the
/// position in the new tokens) whose second elements (positions in the old
/// tokens) also increase, each pair weighing `weight(pair)`: the most text
/// that can stay where it is, so what moves is the smaller part.
fn heaviest_increasing(
    pairs: &[(usize, usize)],
    weight: impl Fn((usize, usize)) -> u64,
) -> Vec<(usize, usize)> {
    // Ranks of the old positions, for a Fenwick tree of the best run
    // ending below each rank.
    let mut ranks: Vec<usize> = pairs.iter().map(|pair| pair.1).collect();
    ranks.sort_unstable();
    let mut tree: Vec<(u64, Option<usize>)> = vec![(0, None); ranks.len() + 1];
    let mut previous: Vec<Option<usize>> = vec![None; pairs.len()];
    let mut best = (0u64, None);
    for (index, &pair) in pairs.iter().enumerate() {
        let rank = ranks.partition_point(|&old| old < pair.1);
        // The heaviest run ending at a rank below this one.
        let mut below = (0u64, None);
        let mut at = rank;
        while at > 0 {
            if tree[at].0 > below.0 {
                below = tree[at];
            }
            at &= at - 1;
        }
        previous[index] = below.1;
        let total = (below.0 + weight(pair), Some(index));
        if total.0 > best.0 {
            best = total;
        }
        let mut at = rank + 1;
        while at < tree.len() {
            if total.0 > tree[at].0 {
                tree[at] = total;
            }
            at += at.isolate_lowest_one();
        }
    }
    let mut run = Vec::new();
    let mut at = best.1;
    while let Some(index) = at {
        run.push(pairs[index]);
        at = previous[index];
    }
    run.reverse();
    run
}

/// The diff of `a[a0..a1]` into `b[b0..b1]` by Myers' linear-space
/// search: each range splits at a point on an optimal edit path (see
/// [`middle_snake`]) and both halves are diffed, the first half first.
///
/// The ranges wait on an explicit stack, not the call stack: past
/// [`MAX_EDIT_DISTANCE`] a split can be near one end, so a long heavily
/// edited value splits thousands of times in a row, and recursing that deep
/// overflows a small stack (a WASM module's, an iOS secondary thread's)
/// where a larger one succeeds: one platform would crash on a merge another
/// completes (see "Determinism" in the crate docs). The order of the
/// hunks and of the work spent is that of the recursion.
#[allow(clippy::too_many_arguments)]
fn diff_range(
    a: &[u32],
    b: &[u32],
    a0: usize,
    a1: usize,
    b0: usize,
    b1: usize,
    out: &mut Vec<Hunk>,
    work: &mut Work,
) -> Result<(), OverBudget> {
    let mut pending = vec![(a0, a1, b0, b1)];
    while let Some((mut a0, mut a1, mut b0, mut b1)) = pending.pop() {
        while a0 < a1 && b0 < b1 && a[a0] == b[b0] {
            a0 += 1;
            b0 += 1;
        }
        while a0 < a1 && b0 < b1 && a[a1 - 1] == b[b1 - 1] {
            a1 -= 1;
            b1 -= 1;
        }
        if a0 == a1 || b0 == b1 {
            if a0 != a1 || b0 != b1 {
                out.push(Hunk {
                    old: (a0, a1),
                    new: (b0, b1),
                });
            }
            continue;
        }
        match middle_snake(&a[a0..a1], &b[b0..b1], work)? {
            Some((x, y)) => {
                // The second half waits beneath the first.
                pending.push((a0 + x, a1, b0 + y, b1));
                pending.push((a0, a0 + x, b0, b0 + y));
            }
            None => out.push(Hunk {
                old: (a0, a1),
                new: (b0, b1),
            }),
        }
    }
    Ok(())
}

/// A split point (x, y) on an optimal edit path of `a` into `b` that is
/// neither (0, 0) nor the end, found by the forward and reverse Myers
/// searches meeting, or past [`MAX_EDIT_DISTANCE`] the furthest point the
/// forward search reached.
fn middle_snake(
    a: &[u32],
    b: &[u32],
    work: &mut Work,
) -> Result<Option<(usize, usize)>, OverBudget> {
    // Diagonals, offsets and the edit bound combine both values' lengths:
    // `i64` on every target, never `isize` (32-bit on wasm32).
    let (n, m) = (a.len() as i64, b.len() as i64);
    let max = ((n + m + 1) / 2).min(MAX_EDIT_DISTANCE as i64);
    let delta = n - m;
    let odd = delta % 2 != 0;
    let offset = max + 1;
    let size = (2 * max + 3) as usize;
    let mut forward = vec![0i64; size];
    let mut reverse = vec![0i64; size];
    for d in 0..=max {
        // Each diagonal visited both ways, and each token slid over.
        let mut steps = 2 * (d as u64 + 1);
        let mut k = -d;
        while k <= d {
            let i = (k + offset) as usize;
            let mut x = if k == -d || (k != d && forward[i - 1] < forward[i + 1]) {
                forward[i + 1]
            } else {
                forward[i - 1] + 1
            };
            let mut y = x - k;
            let (x0, y0) = (x, y);
            while x < n && y < m && a[x as usize] == b[y as usize] {
                x += 1;
                y += 1;
            }
            steps += (x - x0) as u64;
            forward[i] = x;
            let rk = delta - k;
            if odd && rk > -d && rk < d {
                let ri = (rk + offset) as usize;
                if forward[i] + reverse[ri] >= n {
                    work.spend(steps)?;
                    return Ok(split(x0, y0, x, y, n, m));
                }
            }
            k += 2;
        }
        let mut k = -d;
        while k <= d {
            let i = (k + offset) as usize;
            let mut x = if k == -d || (k != d && reverse[i - 1] < reverse[i + 1]) {
                reverse[i + 1]
            } else {
                reverse[i - 1] + 1
            };
            let mut y = x - k;
            let start = x;
            while x < n && y < m && a[(n - x - 1) as usize] == b[(m - y - 1) as usize] {
                x += 1;
                y += 1;
            }
            steps += (x - start) as u64;
            reverse[i] = x;
            let fk = delta - k;
            if !odd && fk >= -d && fk <= d {
                let fi = (fk + offset) as usize;
                if forward[fi] + reverse[i] >= n {
                    work.spend(steps)?;
                    let (fx, fy) = (n - x, m - y);
                    return Ok(split(fx, fy, fx, fy, n, m));
                }
            }
            k += 2;
        }
        work.spend(steps)?;
    }
    // Too costly to find the shortest edit: split where the forward search
    // got furthest. The part before it costs at most `max` edits; the rest
    // is diffed on its own.
    let mut best: Option<(i64, i64)> = None;
    let mut k = -max;
    while k <= max {
        let x = forward[(k + offset) as usize];
        let y = x - k;
        let on_grid = (0..=n).contains(&x) && (0..=m).contains(&y);
        if on_grid && best.is_none_or(|(bx, by)| x + y > bx + by) {
            best = Some((x, y));
        }
        k += 2;
    }
    Ok(best.and_then(|(x, y)| split(x, y, x, y, n, m)))
}

/// A split strictly inside the problem: the snake's start, or its end when
/// the start is a corner. The recursion then always shrinks.
fn split(x0: i64, y0: i64, x1: i64, y1: i64, n: i64, m: i64) -> Option<(usize, usize)> {
    let inside = |x: i64, y: i64| (x, y) != (0, 0) && (x, y) != (n, m);
    if inside(x0, y0) {
        Some((x0 as usize, y0 as usize))
    } else if inside(x1, y1) {
        Some((x1 as usize, y1 as usize))
    } else {
        None
    }
}

/// `text` cut into the tokens a merge keeps whole.
pub(crate) fn tokenize(format: TextFormat, text: &str) -> Vec<&str> {
    let mut tokens = Vec::new();
    let mut rest = text;
    let mut line_start = true;
    while !rest.is_empty() {
        let len = token_len(format, rest, line_start);
        let (token, tail) = rest.split_at(len);
        line_start = token.ends_with('\n');
        tokens.push(token);
        rest = tail;
    }
    tokens
}

/// How far a tag, link destination or entity is looked for (each search
/// also stops at what cannot be inside one): an unclosed `<`, `](` or `&`
/// is then one char, and cutting a value stays linear. No rule looks
/// further past where its token starts, or more than a character or two
/// past where it ends: [`crate::TokenCache`] reuses kept tokens that end
/// well before an edit on that bound, so a rule that looks further must
/// raise its `LOOKAHEAD` too.
pub(crate) const TAG_MAX_BYTES: usize = 512;
const ENTITY_MAX_BYTES: usize = 32;

/// The byte length of the token `rest` starts with (at least one char),
/// with the marks, joiners and modifiers that complete its last character.
pub(crate) fn token_len(format: TextFormat, rest: &str, line_start: bool) -> usize {
    let mut len = base_token_len(format, rest, line_start);
    // Two regional indicators make one flag.
    let regional = |c: Option<char>| c.is_some_and(|c| ('\u{1F1E6}'..='\u{1F1FF}').contains(&c));
    if regional(rest.chars().next()) && regional(rest[len..].chars().next()) {
        len += 4;
    }
    len + grapheme_tail(&rest[len..])
}

/// How much of `rest` continues the character before it: combining marks,
/// variation selectors and emoji modifiers, and after a zero-width joiner
/// the character it joins (with its own tail).
fn grapheme_tail(rest: &str) -> usize {
    let mut at = 0;
    let mut chars = rest.chars();
    while let Some(c) = chars.next() {
        if c == '\u{200d}' {
            at += c.len_utf8();
            match chars.next() {
                Some(joined) => at += joined.len_utf8(),
                None => break,
            }
        } else if extends(c) {
            at += c.len_utf8();
        } else {
            break;
        }
    }
    at
}

fn base_token_len(format: TextFormat, rest: &str, line_start: bool) -> usize {
    let first = rest.chars().next().expect("non-empty");
    let run = |pred: &dyn Fn(char) -> bool| -> usize {
        rest.char_indices()
            .find(|(_, c)| !pred(*c))
            .map_or(rest.len(), |(at, _)| at)
    };
    match format {
        TextFormat::Html => {
            if first == '<'
                && let Some(end) = rest
                    .bytes()
                    .take(TAG_MAX_BYTES)
                    .skip(1)
                    .position(|b| b == b'>' || b == b'<')
                    .map(|at| at + 1)
                && rest.as_bytes()[end] == b'>'
            {
                return end + 1;
            }
            if first == '&'
                && let Some(end) = rest
                    .bytes()
                    .take(ENTITY_MAX_BYTES)
                    .skip(1)
                    .position(|b| !(b.is_ascii_alphanumeric() || b == b'#'))
                    .map(|at| at + 1)
                && rest.as_bytes()[end] == b';'
            {
                return end + 1;
            }
        }
        TextFormat::Markdown => {
            if matches!(
                first,
                '*' | '_' | '~' | '`' | '#' | '=' | '-' | '>' | '+' | '|'
            ) {
                return run(&|c| c == first);
            }
            if line_start && first.is_ascii_digit() {
                let digits = run(&|c| c.is_ascii_digit());
                if rest[digits..].starts_with(". ") || rest[digits..].starts_with(") ") {
                    return digits + 1;
                }
            }
            if rest.starts_with("](")
                && let Some(end) = rest
                    .bytes()
                    .take(TAG_MAX_BYTES)
                    .skip(2)
                    .position(|b| matches!(b, b')' | b'\n' | b'[' | b']'))
                    .map(|at| at + 2)
                && rest.as_bytes()[end] == b')'
            {
                return end + 1;
            }
            if rest.starts_with("![") {
                return 2;
            }
        }
        TextFormat::Plain => {}
    }
    if word(first) {
        run(&|c| word(c) || extends(c))
    } else {
        first.len_utf8()
    }
}

/// Whether `c` belongs to a word: an ASCII letter or digit, or any other
/// character outside the punctuation, symbol and space blocks and the
/// scripts written without spaces between words (whose characters are
/// tokens of their own, as are emoji). The tables are fixed here, not taken
/// from the toolchain's Unicode version, so every authority cuts a value
/// the same way.
fn word(c: char) -> bool {
    if c.is_ascii() {
        return c.is_ascii_alphanumeric();
    }
    let c = c as u32;
    let not_word: &[(u32, u32)] = &[
        (0x0080, 0x00BF), // Latin-1 controls, punctuation and symbols
        (0x00D7, 0x00D7), // ×
        (0x00F7, 0x00F7), // ÷
        (0x0E00, 0x0FFF), // Thai, Lao, Tibetan
        (0x1000, 0x109F), // Myanmar
        (0x1680, 0x1680), // Ogham space
        (0x1780, 0x17FF), // Khmer
        (0x2000, 0x2BFF), // spaces, punctuation, symbols, arrows, math, shapes
        (0x2E00, 0x2E7F), // supplemental punctuation
        (0x2E80, 0x303F), // CJK radicals, ideographic description, CJK punctuation
        (0x3040, 0x31FF), // kana, bopomofo, CJK strokes
        (0x3400, 0x4DBF), // CJK extension A
        (0x4E00, 0x9FFF), // CJK unified ideographs
        (0xA000, 0xA4CF), // Yi
        (0xF900, 0xFAFF), // CJK compatibility ideographs
        (0xFE30, 0xFE4F), // CJK compatibility forms
        (0xFE50, 0xFE6F), // small form variants
        (0xFF00, 0xFF0F), // fullwidth punctuation
        (0xFF1A, 0xFF20),
        (0xFF3B, 0xFF40),
        (0xFF5B, 0xFF65),
        (0xFF66, 0xFF9F),   // halfwidth kana
        (0xFFF0, 0xFFFF),   // specials
        (0x1F000, 0x1FAFF), // emoji and pictographs
        (0x20000, 0x3FFFF), // CJK extensions B on
    ];
    !not_word.iter().any(|&(lo, hi)| (lo..=hi).contains(&c))
}

/// Whether `c` is white space: Unicode's `White_Space` property, fixed here
/// as of Unicode 6.3 (unchanged through 16.0) rather than taken from the
/// toolchain's `char::is_whitespace`, so every build decides alike.
fn white_space(c: char) -> bool {
    matches!(
        c,
        '\u{9}'..='\u{d}'
            | ' '
            | '\u{85}'
            | '\u{a0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200a}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202f}'
            | '\u{205f}'
            | '\u{3000}'
    )
}

/// Whether `c` completes the character before it rather than starting one:
/// a combining mark, variation selector, emoji skin-tone modifier or tag.
fn extends(c: char) -> bool {
    let c = c as u32;
    let marks: &[(u32, u32)] = &[
        (0x0300, 0x036F),
        // Marks of the scripts whose letters are tokens of their own.
        (0x0E31, 0x0E31),
        (0x0E34, 0x0E3A),
        (0x0E47, 0x0E4E),
        (0x0EB1, 0x0EB1),
        (0x0EB4, 0x0EBC),
        (0x0EC8, 0x0ECE),
        (0x0F18, 0x0F19),
        (0x0F35, 0x0F35),
        (0x0F37, 0x0F37),
        (0x0F39, 0x0F39),
        (0x0F3E, 0x0F3F),
        (0x0F71, 0x0F84),
        (0x0F86, 0x0F87),
        (0x0F8D, 0x0FBC),
        (0x0FC6, 0x0FC6),
        (0x102B, 0x103E),
        (0x1056, 0x1059),
        (0x105E, 0x1060),
        (0x1062, 0x1064),
        (0x1067, 0x106D),
        (0x1071, 0x1074),
        (0x1082, 0x108D),
        (0x108F, 0x108F),
        (0x109A, 0x109D),
        (0x17B4, 0x17D3),
        (0x17DD, 0x17DD),
        (0x3099, 0x309A),
        (0x1AB0, 0x1AFF),
        (0x1DC0, 0x1DFF),
        (0x20D0, 0x20FF),
        (0xFE00, 0xFE0F),
        (0xFE20, 0xFE2F),
        (0x1F3FB, 0x1F3FF),
        (0xE0020, 0xE007F),
        (0xE0100, 0xE01EF),
    ];
    marks.iter().any(|&(lo, hi)| (lo..=hi).contains(&c))
}

#[cfg(test)]
mod tests {
    /// Skipping the shared ends changes nothing: random token sequences
    /// and edits of them (repeated words, non-anchoring punctuation, moved
    /// blocks, edits at either end, nothing shared, nothing changed) give
    /// the same hunks as interning every token, spend the same work, and
    /// run out of a tight budget at the same diffs.
    #[test]
    fn a_diff_that_skips_the_shared_ends_is_the_same_diff() {
        let vocabulary = [
            "alpha", "beta", "gamma", "delta", " ", " ", "\n", ".", ",", "**", "1.", "</li>", "x",
            "y", "zeta", "eta",
        ];
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % n as u64) as usize
        };
        for round in 0..4000 {
            let len = next(300);
            let old: Vec<&str> = (0..len)
                .map(|_| vocabulary[next(vocabulary.len())])
                .collect();
            let mut new = old.clone();
            for _ in 0..next(8) {
                let at = next(new.len() + 1);
                match next(4) {
                    0 => new.insert(at, vocabulary[next(vocabulary.len())]),
                    1 if at < new.len() => {
                        new.remove(at);
                    }
                    2 if at < new.len() => new[at] = vocabulary[next(vocabulary.len())],
                    _ if new.len() > 4 => {
                        // A block moved elsewhere.
                        let from = next(new.len() - 3);
                        let block: Vec<&str> = new.drain(from..from + 3).collect();
                        let to = next(new.len() + 1);
                        new.splice(to..to, block);
                    }
                    _ => {}
                }
            }
            if round % 50 == 0 {
                new = (0..next(300))
                    .map(|_| vocabulary[next(vocabulary.len())])
                    .collect();
            }
            let budget = match round % 4 {
                0 => MERGE_WORK_BUDGET,
                _ => next(2000) as u64,
            };
            let (mut work, mut reference) = (Work::new(budget), Work::new(budget));
            let skipped = diff(&old, &new, &mut work);
            let every = diff_interning_every_token(&old, &new, &mut reference);
            match (skipped, every) {
                (Ok(skipped), Ok(every)) => {
                    assert_eq!(skipped, every, "round {round}: {old:?} -> {new:?}");
                    assert_eq!(work.left, reference.left, "round {round}");
                }
                (Err(OverBudget), Err(OverBudget)) => {}
                (skipped, every) => {
                    panic!("round {round}: {skipped:?} vs {every:?} at budget {budget}")
                }
            }
        }
    }

    use super::*;

    fn merge(base: &str, held: &str, incoming: &str) -> String {
        merge3(TextFormat::Plain, base, held, incoming)
    }

    #[test]
    fn disjoint_edits_both_apply() {
        assert_eq!(
            merge("The cat sat.", "The black cat sat.", "The cat slept."),
            "The black cat slept."
        );
    }

    #[test]
    fn inserts_at_one_point_keep_seq_order() {
        assert_eq!(merge("Hi", "Hi!", "Hi?"), "Hi!?");
    }

    #[test]
    fn two_people_typing_into_one_word_both_keep_their_letters() {
        // Disjoint spots in one word: both land where they were typed.
        assert_eq!(merge("banana", "banXana", "banaYna"), "banXaYna");
        // One spot: both keep every letter, the held ones first.
        assert_eq!(merge("cat", "cart", "cast"), "carst");
        assert_eq!(merge("cat", "cast", "cart"), "casrt");
        // An insert next to a delete in one word.
        assert_eq!(merge("hello", "heXllo", "helo"), "heXlo");
        // Once both people's keystrokes have merged into one word, it holds
        // insertions at several places; the next keystroke on either side
        // still merges by letter, in both orders (at one spot, the held
        // letters first).
        assert_eq!(
            merge("-- XYZ--", "-- abXYZcd--", "-- XYZW--"),
            "-- abXYZcdW--"
        );
        assert_eq!(
            merge("-- XYZ--", "-- XYZW--", "-- abXYZcd--"),
            "-- abXYZWcd--"
        );
        // A word one side turned into markup is never cut: the tag or link
        // destination stays whole, and the later write wins the word.
        for (format, held) in [
            (TextFormat::Html, "a <a href=\"kit\">kits</a> b"),
            (TextFormat::Markdown, "a [kits](http://kit.io) b"),
        ] {
            for (first, second) in [(held, "a kiXt b"), ("a kiXt b", held)] {
                // The later write wins the word, whole.
                assert_eq!(merge3(format, "a kit b", first, second), second);
            }
        }
        // A list marker is not a number to type into.
        for (first, second) in [("1. 2 apples", "1X2 apples"), ("1X2 apples", "1. 2 apples")] {
            let merged = merge3(TextFormat::Markdown, "12 apples", first, second);
            assert!(!merged.contains("1X."), "{merged:?}");
        }
        // A number typed into, beside letters typed around it.
        assert_eq!(merge("-- 0--", "-- AB0--", "-- 01--"), "-- AB01--");
        assert_eq!(merge("v 2025", "v 20256", "v 20257"), "v 202567");
        // Deletions at several places, beside an insert.
        assert_eq!(merge("banana", "bnna", "banXana"), "bnXna");
        // A word only one side typed into merges whole, as before.
        assert_eq!(
            merge("the cat sat", "the cart sat", "the cat sat down"),
            "the cart sat down"
        );
    }

    #[test]
    fn typing_into_one_word_never_splits_a_character() {
        // A vowel sign typed on its own never lands on the other side's
        // letter: a Devanagari word merges whole.
        for (held, incoming) in [("कि", "कत"), ("कत", "कि")] {
            assert_eq!(merge("क", held, incoming), incoming);
        }
        assert!(!cuttable("कि"));
        assert!(cuttable("café") && cuttable("кот") && cuttable("猫です"));
        // A combining accent stays on its letter.
        for (held, incoming) in [("cafe\u{301}", "cafes"), ("cafes", "cafe\u{301}")] {
            let merged = merge("cafe", held, incoming);
            assert!(!merged.contains("s\u{301}"), "{merged:?}");
        }
        // A joiner stays with what it joins.
        for (held, incoming) in [("a\u{200d}b", "aXb"), ("aXb", "a\u{200d}b")] {
            let merged = merge("ab", held, incoming);
            assert!(!merged.contains("X\u{200d}"), "{merged:?}");
        }
        assert_eq!(graphemes("ne\u{301}e"), ["n", "e\u{301}", "e"]);
        assert_eq!(
            graphemes("\u{1F1E9}\u{1F1EA}x"),
            ["\u{1F1E9}\u{1F1EA}", "x"]
        );
    }

    #[test]
    fn a_split_out_of_budget_keeps_the_word_level_merge() {
        // Both sides typed into "cat"; elsewhere they edited different
        // words, which the word-level diffs already placed.
        let (base, held, incoming) = ("one cat two", "uno cart two", "one cast dos");
        let needed = work_of(base, held, incoming);
        let within = |budget| merge3_within(TextFormat::Plain, base, held, incoming, budget);
        // Enough for the word-level merge only: the same-word conflict goes
        // to the incoming write, every other edit stays.
        assert_eq!(within(needed), "uno cast dos");
        assert_eq!(within(u64::MAX), "uno carst dos");
    }

    #[test]
    fn an_identical_change_applies_once() {
        assert_eq!(merge("a b c", "a x b c d", "a x b c"), "a x b c d");
    }

    #[test]
    fn an_insert_inside_a_deleted_span_survives() {
        assert_eq!(
            merge("one two three four", "one four", "one two 2.5 three four"),
            "one 2.5 four"
        );
    }

    #[test]
    fn overlapping_replacements_go_to_the_incoming_write() {
        assert_eq!(
            merge("the quick fox", "the slow fox", "the fast fox"),
            "the fast fox"
        );
    }

    #[test]
    fn unchanged_sides_short_circuit() {
        assert_eq!(merge("a", "a", "b"), "b");
        assert_eq!(merge("a", "b", "a"), "b");
        assert_eq!(merge("a", "b", "b"), "b");
    }

    #[test]
    fn markdown_delimiters_stay_whole() {
        let tokens = tokenize(TextFormat::Markdown, "**bold** and [a link](http://x.y/z)");
        assert!(tokens.contains(&"**"));
        assert!(tokens.contains(&"](http://x.y/z)"));
        // Bolding a word while another edit lands next to it keeps both
        // delimiter runs intact.
        assert_eq!(
            merge3(
                TextFormat::Markdown,
                "make this bold",
                "make **this** bold",
                "make this bold!"
            ),
            "make **this** bold!"
        );
    }

    #[test]
    fn html_tags_stay_whole() {
        let tokens = tokenize(TextFormat::Html, "<p class=\"a\">x &amp; y</p>");
        assert_eq!(tokens[0], "<p class=\"a\">");
        assert!(tokens.contains(&"&amp;"));
        assert!(tokens.contains(&"</p>"));
        assert_eq!(
            merge3(
                TextFormat::Html,
                "<p>one two</p>",
                "<p>one <b>two</b></p>",
                "<p>zero one two</p>"
            ),
            "<p>zero one <b>two</b></p>"
        );
    }

    #[test]
    fn an_insert_beside_a_replacement_keeps_both() {
        // The held write replaces "two three"; the incoming one inserts
        // inside it. Neither replaces what the other did.
        assert_eq!(
            merge(
                "one two three four",
                "one 2-3 four",
                "one two and three four"
            ),
            "one 2-3and  four"
        );
    }

    #[test]
    fn unspaced_scripts_and_graphemes_tokenize_by_character() {
        let tokens = tokenize(TextFormat::Plain, "日本語の文章です");
        assert_eq!(tokens.len(), 8);
        // Two inserts into one sentence both land.
        assert_eq!(
            merge(
                "日本語の文章です",
                "日本語の長い文章です",
                "日本語の文章でした"
            ),
            "日本語の長い文章でした"
        );
        assert_eq!(
            tokenize(TextFormat::Plain, "cafe\u{301} au lait")[0],
            "cafe\u{301}"
        );
        assert_eq!(tokenize(TextFormat::Plain, "👍🏽!"), vec!["👍🏽", "!"]);
        assert_eq!(tokenize(TextFormat::Plain, "🇩🇪🇫🇷"), vec!["🇩🇪", "🇫🇷"]);
        assert_eq!(
            tokenize(TextFormat::Plain, "กินข้าว"),
            vec!["กิ", "น", "ข้", "า", "ว"]
        );
        assert_eq!(
            tokenize(TextFormat::Plain, "か\u{3099}"),
            vec!["か\u{3099}"]
        );
        assert_eq!(
            tokenize(TextFormat::Plain, "👩\u{200d}💻 x")[0],
            "👩\u{200d}💻"
        );
    }

    #[test]
    fn unclosed_delimiters_are_one_char_and_cutting_stays_linear() {
        assert_eq!(
            tokenize(TextFormat::Html, "< b then\n<p>")[..3],
            ["<", " ", "b"]
        );
        assert!(tokenize(TextFormat::Html, "a<p>b").contains(&"<p>"));
        assert_eq!(tokenize(TextFormat::Html, "&amp x;")[0], "&");
        assert_eq!(tokenize(TextFormat::Markdown, "](x\ny)")[0], "]");
        for (format, unit) in [
            (TextFormat::Html, "1 < 2 "),
            (TextFormat::Html, "a & b "),
            (TextFormat::Markdown, "]( x "),
        ] {
            let text = unit.repeat(400_000 / unit.len());
            let started = std::time::Instant::now();
            let tokens = tokenize(format, &text);
            assert_eq!(tokens.concat(), text);
            assert!(
                started.elapsed() < std::time::Duration::from_secs(2),
                "{unit:?} took {:?}",
                started.elapsed()
            );
        }
    }

    /// The diff steps [`merge3`] spends on these values.
    /// The work a plain merge spends: both diffs, and the search for
    /// blocks each side moved.
    fn work_of(base: &str, held: &str, incoming: &str) -> u64 {
        let tokens = |text| tokenize(TextFormat::Plain, text);
        let (base, held, incoming) = (tokens(base), tokens(held), tokens(incoming));
        let mut work = Work::new(u64::MAX);
        let ours = diff(&base, &held, &mut work).unwrap();
        let theirs = diff(&base, &incoming, &mut work).unwrap();
        moves(&base, &held, &ours, &mut work).unwrap();
        moves(&base, &incoming, &theirs, &mut work).unwrap();
        u64::MAX - work.left
    }

    #[test]
    fn the_search_for_moved_blocks_counts_against_the_budget() {
        let base = "Load the van early. Soundcheck at five. Doors at eight.";
        let held = "Soundcheck at five. Doors at eight. Load the van early.";
        let incoming = "Load the van very early. Soundcheck at five. Doors at eight.";
        let tokens = |text| tokenize(TextFormat::Plain, text);
        let mut diffs_only = Work::new(u64::MAX);
        diff(&tokens(base), &tokens(held), &mut diffs_only).unwrap();
        diff(&tokens(base), &tokens(incoming), &mut diffs_only).unwrap();
        let needed = work_of(base, held, incoming);
        assert!(
            needed > u64::MAX - diffs_only.left,
            "moves were not charged"
        );
        let within = |budget| merge3_within(TextFormat::Plain, base, held, incoming, budget);
        assert_eq!(
            within(needed),
            "Soundcheck at five. Doors at eight. Load the van very early."
        );
        assert_eq!(within(needed - 1), incoming);
    }

    #[test]
    fn end_tags_html_leaves_out_stay_left_out() {
        // `<p>` needs no end tag: a merge keeps the sides' paragraphs as
        // they wrote them, and still drops a tag the merge itself orphaned.
        assert_eq!(
            merge3(TextFormat::Html, "<p>a<p>b", "<p>a<p>bc", "<p>xa<p>b"),
            "<p>xa<p>bc"
        );
        assert_eq!(
            merge3(
                TextFormat::Html,
                "<ul><li>one<li>two</ul>",
                "<ul><li>one<li>two<li>three</ul>",
                "<ul><li>uno<li>two</ul>"
            ),
            "<ul><li>uno<li>two<li>three</ul>"
        );
    }

    #[test]
    fn past_the_work_budget_the_incoming_value_stands() {
        let (base, held, incoming) = ("a b c d e", "a B c d e", "a b c D e");
        let needed = work_of(base, held, incoming);
        let within = |budget| merge3_within(TextFormat::Plain, base, held, incoming, budget);
        assert_eq!(within(needed), "a B c D e");
        assert_eq!(within(needed - 1), incoming);
    }

    #[test]
    fn dissimilar_large_values_merge_in_linear_time() {
        // Every token differs: one hunk per token on each side.
        let base: String = (0..120_000).map(|i| format!("b{i:06} ")).collect();
        let held: String = (0..120_000).map(|i| format!("h{i:06} ")).collect();
        let incoming: String = (0..120_000).map(|i| format!("i{i:06} ")).collect();
        assert!(base.len() > 900_000, "{}", base.len());
        let started = std::time::Instant::now();
        let merged = merge(&base, &held, &incoming);
        // Every span overlaps: the incoming value, merged or past the budget.
        assert_eq!(merged, incoming);
        let limit = if cfg!(debug_assertions) { 60 } else { 5 };
        assert!(
            started.elapsed() < std::time::Duration::from_secs(limit),
            "took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn heavily_edited_values_lose_no_edits() {
        // Distinct words, so every edit lands in a token of its own.
        let words: Vec<String> = (0..60_000).map(|i| format!("w{i}")).collect();
        let base = words.join(" ");
        let edited = |side: char, every: usize, from: usize| {
            let mut out = words.clone();
            let mut markers = Vec::new();
            for i in (from..out.len()).step_by(every) {
                let marker = format!("{side}{i}");
                out[i] = format!("{} {marker}", out[i]);
                markers.push(marker);
            }
            (out.join(" "), markers)
        };
        // Thousands of edits a side: far past one search's bound.
        let (held, held_markers) = edited('H', 13, 0);
        let (incoming, incoming_markers) = edited('I', 17, 5);
        // Far inside the budget.
        assert!(work_of(&base, &held, &incoming) < MERGE_WORK_BUDGET / 4);
        let merged = merge(&base, &held, &incoming);
        let words: std::collections::HashSet<&str> = merged.split(' ').collect();
        let lost = held_markers
            .iter()
            .chain(&incoming_markers)
            .filter(|marker| !words.contains(marker.as_str()))
            .count();
        assert_eq!(lost, 0, "{lost} edits lost");
    }

    /// A small deterministic generator, so the property test needs no
    /// dependency.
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

    const WORDS: [&str; 8] = ["alpha", "beta", "gamma", " ", "\n", ".", "ü", "delta"];

    fn random_text(rng: &mut Rng, len: usize) -> String {
        (0..len).map(|_| WORDS[rng.below(WORDS.len())]).collect()
    }

    /// Up to three random inserts or (with `delete`) deletes at token
    /// boundaries of `text`, with the inserted markers (unique to `side`).
    fn random_edit(
        rng: &mut Rng,
        text: &str,
        side: char,
        delete: bool,
    ) -> (String, Option<Vec<String>>) {
        let tokens = tokenize(TextFormat::Plain, text);
        let mut out: Vec<String> = tokens.iter().map(|t| (*t).to_owned()).collect();
        let mut inserted = Vec::new();
        for n in 0..1 + rng.below(3) {
            if delete {
                if !out.is_empty() {
                    let at = rng.below(out.len());
                    out.remove(at);
                }
            } else {
                let at = rng.below(out.len() + 1);
                let marker = format!("[{side}{n}]");
                inserted.push(marker.clone());
                out.insert(at, marker);
            }
        }
        // Only edits that keep the other tokens whole are pure inserts or
        // deletes once retokenized (deleting a separator joins two words).
        let text = out.concat();
        let markers: Vec<String> = out
            .iter()
            .flat_map(|t| tokenize(TextFormat::Plain, t))
            .map(str::to_owned)
            .collect();
        let whole = tokenize(TextFormat::Plain, &text) == markers;
        (text, whole.then_some(inserted))
    }

    #[test]
    fn random_concurrent_inserts_all_survive() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let mut checked = 0;
        for _ in 0..2000 {
            let len = rng.below(30);
            let base = random_text(&mut rng, len);
            let (held_deletes, incoming_deletes) = (rng.below(2) == 0, rng.below(2) == 0);
            let (held, held_inserts) = random_edit(&mut rng, &base, 'H', held_deletes);
            let (incoming, incoming_inserts) = random_edit(&mut rng, &base, 'I', incoming_deletes);
            let merged = merge(&base, &held, &incoming);
            // Deterministic, and merging a side with itself changes nothing.
            assert_eq!(merged, merge(&base, &held, &incoming));
            assert_eq!(merge(&base, &held, &held), held);
            assert_eq!(merge(&base, &held, &base), held);
            // Pure inserts and deletes never conflict: every insert survives.
            let (Some(held_inserts), Some(incoming_inserts)) = (held_inserts, incoming_inserts)
            else {
                continue;
            };
            checked += 1;
            for marker in held_inserts.iter().chain(&incoming_inserts) {
                assert!(
                    merged.contains(marker.as_str()),
                    "{marker} lost: base {base:?} held {held:?} incoming {incoming:?} -> {merged:?}"
                );
            }
        }
        assert!(
            checked > 1000,
            "only {checked} cases kept their tokens whole"
        );
    }

    /// A long, heavily edited value with no anchoring words (digits only)
    /// splits its diff thousands of times in a row. Those splits wait on an
    /// explicit stack, so the merge runs to the same end (here, past the
    /// budget) on a 64 KiB thread, an unoptimised build included, as on a
    /// large native stack: a WASM module or iOS secondary thread cannot
    /// crash on a merge another platform completes. White-box (a small
    /// thread stack) because stack use is not visible through the API.
    #[test]
    fn deep_diffs_fit_a_small_stack() {
        let digits = |seed: u64| {
            let mut state = seed;
            (0..200_000)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    format!("{} ", state % 10)
                })
                .collect::<String>()
        };
        let (base, held, incoming) = (digits(1), digits(2), digits(3));
        let merged = std::thread::Builder::new()
            .stack_size(64 * 1024)
            .spawn(move || try_merge3(TextFormat::Plain, &base, &held, &incoming))
            .expect("spawn")
            .join()
            .expect("no stack overflow");
        assert_eq!(merged, None, "past the budget, the write stands as sent");
    }

    /// The merge's white space is Unicode's `White_Space`, fixed in this
    /// crate. This toolchain agrees with it on every char; a later Rust
    /// whose Unicode tables differ fails here, and the fixed table (which
    /// merge-function version 1 is pinned to) stays as it is.
    #[test]
    fn white_space_is_fixed_and_matches_this_toolchain() {
        for c in (0..=0x10FFFF).filter_map(char::from_u32) {
            assert_eq!(white_space(c), c.is_whitespace(), "U+{:04X}", c as u32);
        }
    }
}
