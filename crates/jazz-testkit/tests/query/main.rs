mod support {
    pub use jazz_testkit::*;
}

mod common;
// Enable the copied suites one at a time as each public-API migration lands.
mod joins;
mod nested_fk_subscriptions;
mod ordered_includes;
mod pagination;
mod recursive_queries;
mod subqueries;
mod subscriptions;
mod writer_nested_subscriptions;
