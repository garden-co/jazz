//! The pulls an upstream still answers, so that nodes on their way are
//! not asked for again.
//!
//! A range pull names a node it lacks and is answered with every node
//! beneath it that the range covers, in several `Chunks` messages. The first
//! of them already names, to this store, nodes that only the later ones
//! bring: a read run again in between finds them absent. Asked for then,
//! they would be sent twice. So each pull notes which part of the tree its
//! answer brings: what starts there waits here until an answer ended, and
//! only what is still absent then is asked for. What starts beyond it is
//! asked for meanwhile, so a large value does not stop between answers.
//!
//! Nor is more asked for than the upstream answers at once: one pull stands
//! for at most one answer's bytes of it, and what is under way for at most
//! [`WINDOW`]. An upstream keeps what is beyond for later, and may then come
//! back to it only when it next happens to run. One value takes at most
//! [`VALUE_WINDOW`] of it, so another never waits for all of a large one.
//!
//! An answer ends with a message of fewer than [`CHUNK_BATCH_BYTES`] of
//! nodes; every message before it carries at least as many (SPEC 19.8). An
//! end taken for another answer's costs a repeated download, never a wrong
//! read. A new link starts anew ([`Answers::reset`]).
//!
//! [`CHUNK_BATCH_BYTES`]: super::CHUNK_BATCH_BYTES

use std::collections::{BTreeSet, HashMap};
use std::ops::Range;

use super::{ANSWER_PULL_BYTES, ChunkRequest, PULL_BYTES, WirePull};

/// The most bytes the answers under way may stand for before more waits:
/// less than one `ChunkRequests` is answered with, since a pull's answer may
/// run over what was asked by a node.
const WINDOW: u64 = (ANSWER_PULL_BYTES - PULL_BYTES) as u64;
/// The most of it one value may take.
const VALUE_WINDOW: u64 = 2 * PULL_BYTES as u64;

/// One pull under way.
struct Pulling {
    root: [u8; 32],
    /// The range it asked for; `None` brings only what it named.
    span: Option<(u64, u64)>,
    /// The part of the tree its answer brings.
    covers: Range<u64>,
    named: Vec<ChunkRequest>,
    /// The bytes it stands for.
    size: u64,
}

/// What waits for an answer to end, of one tree.
#[derive(Default)]
struct Waiting {
    nodes: BTreeSet<ChunkRequest>,
    /// The range the reads waiting for them need.
    span: Option<(u64, u64)>,
}

/// Nodes to ask for now: with the root of their tree and the range to ask.
pub(super) type Freed = Vec<([u8; 32], BTreeSet<ChunkRequest>, Option<(u64, u64)>)>;

#[derive(Default)]
pub(super) struct Answers {
    pulling: Vec<Pulling>,
    waiting: HashMap<[u8; 32], Waiting>,
}

impl Answers {
    /// Whether an answer is under way.
    pub(super) fn any(&self) -> bool {
        !self.pulling.is_empty()
    }

    /// Whether nodes wait for an answer under way.
    pub(super) fn holds_any(&self) -> bool {
        !self.waiting.is_empty()
    }

    /// Whether `request` waits for an answer under way.
    pub(super) fn holds(&self, request: &ChunkRequest) -> bool {
        self.waiting
            .values()
            .any(|waiting| waiting.nodes.contains(request))
    }

    /// Whether an answer under way brings what starts at `at` in `root`'s
    /// tree.
    pub(super) fn brings(&self, root: &[u8; 32], at: u64) -> bool {
        self.pulling
            .iter()
            .any(|pull| pull.root == *root && pull.covers.contains(&at))
    }

    /// Whether a range of `root`'s tree is under way: a node wanted without
    /// saying where it is may be in it.
    pub(super) fn pulls_range_of(&self, root: &[u8; 32]) -> bool {
        self.pulling
            .iter()
            .any(|pull| pull.root == *root && pull.span.is_some())
    }

    /// Whether a pull of `root`'s tree for `size` bytes must wait until an
    /// answer ended.
    pub(super) fn full(&self, root: &[u8; 32], size: u64) -> bool {
        let all: u64 = self.pulling.iter().map(|pull| pull.size).sum();
        let of_value = self.pulling.iter().filter(|pull| pull.root == *root);
        let value: u64 = of_value.map(|pull| pull.size).sum();
        all > 0 && all + size > WINDOW || value > 0 && value + size > VALUE_WINDOW
    }

    /// Hold `pull` back until an answer ended.
    pub(super) fn wait_for_next(&mut self, pull: &WirePull) {
        let waiting = self.waiting.entry(pull.root).or_default();
        waiting.nodes.extend(pull.requests());
        waiting.span = union(waiting.span, pull.span);
    }

    /// Note a pull that goes out, for `size` bytes, and what its answer
    /// brings.
    pub(super) fn sent(&mut self, pull: &WirePull, size: u64, covers: Range<u64>) {
        self.pulling.push(Pulling {
            root: pull.root,
            span: pull.span,
            named: pull.requests().collect(),
            covers,
            size,
        });
    }

    /// A `Chunks` arrived; `ends` if it is the last of its answer, `asked`
    /// says which nodes are still unanswered. An end ends every pull whose
    /// nodes are all answered: answers come one after the other, each names
    /// first what it was asked for, and one may answer several asks (a relay
    /// that had to fetch for them).
    pub(super) fn arrived(&mut self, ends: bool, asked: impl Fn(&ChunkRequest) -> bool) -> Freed {
        let before = self.pulling.len();
        if ends {
            self.pulling.retain(|pull| pull.named.iter().any(&asked));
        }
        if self.pulling.len() == before {
            return Vec::new();
        }
        // What another pull under way brings, or has no room yet, waits again.
        freed(std::mem::take(&mut self.waiting))
    }

    /// Forget the answers under way (their link is gone, say): what they
    /// named and what waits for them.
    pub(super) fn reset(&mut self) -> Freed {
        for pull in std::mem::take(&mut self.pulling) {
            let waiting = self.waiting.entry(pull.root).or_default();
            waiting.nodes.extend(pull.named);
            waiting.span = union(waiting.span, pull.span);
        }
        freed(std::mem::take(&mut self.waiting))
    }
}

fn freed(waiting: HashMap<[u8; 32], Waiting>) -> Freed {
    waiting
        .into_iter()
        .map(|(root, waiting)| (root, waiting.nodes, waiting.span))
        .collect()
}

fn union(a: Option<(u64, u64)>, b: Option<(u64, u64)>) -> Option<(u64, u64)> {
    match (a, b) {
        (Some(a), Some(b)) => Some((a.0.min(b.0), a.1.max(b.1))),
        (a, b) => a.or(b),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One end closes both of two pulls it answered, and neither of two that
    /// still lack what they named: a pull left open would keep its room, and
    /// what waits for it, until some later answer ends.
    #[test]
    fn an_end_closes_every_answered_pull() {
        let mut answers = Answers::default();
        for n in [1, 2] {
            let pull = WirePull {
                table: "photos".into(),
                id: [n; 16],
                key: Default::default(),
                at: Default::default(),
                root: [n; 32],
                nodes: vec![[n; 32]],
                span: Some((0, 100)),
            };
            answers.sent(&pull, 100, 0..100);
        }
        answers.arrived(false, |_| false);
        assert!(answers.any(), "more of the answer is coming");
        answers.arrived(true, |_| true);
        assert_eq!(answers.pulling.len(), 2, "another answer's end");
        answers.arrived(true, |_| false);
        assert!(!answers.any());
    }
}
