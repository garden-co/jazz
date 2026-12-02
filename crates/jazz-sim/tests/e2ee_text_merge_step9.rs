//! Known divergence of the encrypted text merge equivalence fuzz, closed by
//! plan step 9 (branches and serializable hardening): a row deleted through
//! a live draft view while main's text cell has a pending mark (a head
//! tombstone over the inherited row), then another column of it written
//! through the view. The plaintext app shows main's merged text through the
//! draft and frozen views; the encrypted app shows the marked write's value
//! as sent. Deletes through branch views stay out of the fuzz's branched
//! seeds until this passes.
//!
//! Always compiled, so the ignore stays in the workspace's test inventory;
//! it runs the fuzz (`e2ee_text_merge_equivalence.rs`) only with the
//! `e2ee-text-merge` feature: `cargo test -p jazz-sim --features
//! e2ee-text-merge --test e2ee_text_merge_step9 -- --ignored`.

#[cfg(feature = "e2ee-text-merge")]
#[path = "e2ee_text_merge_equivalence.rs"]
#[allow(dead_code)]
mod fuzz;

#[test]
#[ignore = "#5506: plan step 9, a delete through a branch view over a pending mark"]
fn step9_delete_through_a_live_view_over_a_pending_mark() {
    #[cfg(feature = "e2ee-text-merge")]
    fuzz::run_seed_with(11, 60, true);
}
