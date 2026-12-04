//! `text-merge-fuzz SEED CASES [MAX_TOKENS] [MAX_EDITS]`
//!
//! Merges `CASES` random edit scripts from `SEED` and prints one line per
//! case (`index digest`, the FNV-1a of the result, or `none` past the
//! budget), then `total <digest>`. Run natively and as `wasm32-wasip1` with
//! the same arguments, and diff the outputs: the cases are the same on both
//! (the generator is integer only), so any differing line is a merge that
//! diverges between native and WASM, with its seed and index to replay.
//! `--show INDEX` prints that case and its result instead.

use jazz_text::{MERGE_FN, MERGE_WORK_BUDGET, TextFormat};
use jazz_text_conformance::{Rng, fnv1a, format_name, random_case};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let show = args
        .iter()
        .position(|a| a == "--show")
        .map(|at| args[at + 1].parse::<u64>().expect("--show INDEX"));
    let numbers: Vec<u64> = args
        .iter()
        .filter(|a| !a.starts_with("--"))
        .filter_map(|a| a.parse().ok())
        .collect();
    let seed = numbers.first().copied().unwrap_or(1);
    let cases = numbers.get(1).copied().unwrap_or(1000);
    let max_tokens = numbers.get(2).copied().unwrap_or(200);
    let max_edits = numbers.get(3).copied().unwrap_or(12);
    let formats = [TextFormat::Plain, TextFormat::Markdown, TextFormat::Html];
    let mut rng = Rng::new(seed);
    let mut total = Vec::new();
    for index in 0..cases {
        let format = formats[(index % 3) as usize];
        let (base, held, sent) = random_case(&mut rng, format, max_tokens, max_edits);
        // Now and then a tight budget, so where a merge stops is compared too.
        let budget = if rng.chance(10) {
            rng.below(20_000)
        } else {
            MERGE_WORK_BUDGET
        };
        let result = jazz_text::merge(MERGE_FN, format, &base, &held, &sent, budget)
            .expect("current version");
        if show == Some(index) {
            println!("format {}\nbudget {budget}", format_name(format));
            println!("base {base:?}\nheld {held:?}\nsent {sent:?}\nresult {result:?}");
            return;
        }
        let digest = match &result {
            Some(text) => format!("{:016x}", fnv1a(text.as_bytes())),
            None => "none".to_owned(),
        };
        if show.is_none() {
            println!("{index} {digest}");
        }
        total.extend_from_slice(digest.as_bytes());
    }
    println!("total {:016x}", fnv1a(&total));
}
