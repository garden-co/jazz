//! Jazz's integration tests, built as one binary: each flat `tests/*.rs`
//! file is a module here (see dev/gates/test/rust-test-targets.test.mjs).
//! Tests that need a process of their own (durable_file re-executes and
//! measures its binary) stay separate targets.

#[path = "../common/mod.rs"]
mod common;

#[path = "../address_policy_encoding.rs"]
mod address_policy_encoding;
#[path = "../aggregate_nullable_keys.rs"]
mod aggregate_nullable_keys;
#[path = "../aggregate_ordering.rs"]
mod aggregate_ordering;
#[path = "../array_columns.rs"]
mod array_columns;
#[path = "../authorization_scope_reentry.rs"]
mod authorization_scope_reentry;
#[path = "../band_chat_room_list_plan.rs"]
mod band_chat_room_list_plan;
#[path = "../binding_host.rs"]
mod binding_host;
#[path = "../branch_column_evolution.rs"]
mod branch_column_evolution;
#[path = "../branch_view_partial_updates.rs"]
mod branch_view_partial_updates;
#[path = "../branch_view_sync.rs"]
mod branch_view_sync;
#[path = "../branch_views.rs"]
mod branch_views;
#[path = "../bundle_permissions.rs"]
mod bundle_permissions;
#[path = "../catalogue_keeping.rs"]
mod catalogue_keeping;
#[path = "../catalogue_rows.rs"]
mod catalogue_rows;
#[path = "../catalogue_unsupported_versions.rs"]
mod catalogue_unsupported_versions;
#[path = "../claims_change.rs"]
mod claims_change;
#[path = "../claims_registry_refresh.rs"]
mod claims_registry_refresh;
#[path = "../column_defaults.rs"]
mod column_defaults;
#[path = "../column_operators.rs"]
mod column_operators;
#[path = "../column_optionality.rs"]
mod column_optionality;
#[path = "../commit_atomicity_frames.rs"]
mod commit_atomicity_frames;
#[path = "../composite_indexes.rs"]
mod composite_indexes;
#[path = "../counters_across_versions.rs"]
mod counters_across_versions;
#[path = "../create_without_branch.rs"]
mod create_without_branch;
#[path = "../created_by_index.rs"]
mod created_by_index;
#[path = "../created_by_seek.rs"]
mod created_by_seek;
#[path = "../created_by_wake.rs"]
mod created_by_wake;
#[path = "../deferred_durability_acks.rs"]
mod deferred_durability_acks;
#[path = "../deleted_rows.rs"]
mod deleted_rows;
#[path = "../denial_messages.rs"]
mod denial_messages;
#[path = "../deployment_preparation.rs"]
mod deployment_preparation;
#[path = "../draft_first_edits.rs"]
mod draft_first_edits;
#[path = "../dynamic_schema_views.rs"]
mod dynamic_schema_views;
#[path = "../e2ee_author_columns.rs"]
mod e2ee_author_columns;
#[cfg(feature = "e2ee-client")]
#[path = "../e2ee_client_hooks.rs"]
mod e2ee_client_hooks;
#[path = "../e2ee_declarations.rs"]
mod e2ee_declarations;
#[path = "../e2ee_system_tables.rs"]
mod e2ee_system_tables;
#[path = "../e2ee_text_merge_marks.rs"]
mod e2ee_text_merge_marks;
#[path = "../e2ee_text_merge_resolutions.rs"]
mod e2ee_text_merge_resolutions;
#[path = "../e2ee_text_merge_schema.rs"]
mod e2ee_text_merge_schema;
#[path = "../e2ee_text_merge_serializable.rs"]
mod e2ee_text_merge_serializable;
#[path = "../e2ee_text_merge_wire.rs"]
mod e2ee_text_merge_wire;
#[path = "../encryption_stage.rs"]
mod encryption_stage;
#[path = "../enum_tags.rs"]
mod enum_tags;
#[path = "../error_code_strings.rs"]
mod error_code_strings;
#[path = "../existential_joins.rs"]
mod existential_joins;
#[path = "../explain_read_clauses.rs"]
mod explain_read_clauses;
#[path = "../fanout_correlation.rs"]
mod fanout_correlation;
#[path = "../fanout_differential.rs"]
mod fanout_differential;
#[path = "../fanout_policy_pins.rs"]
mod fanout_policy_pins;
#[path = "../first_release_pins.rs"]
mod first_release_pins;
#[path = "../flat_joins.rs"]
mod flat_joins;
#[path = "../follow_memo.rs"]
mod follow_memo;
#[path = "../follow_memo_policy.rs"]
mod follow_memo_policy;
#[path = "../fresh_store_mixed_lineages.rs"]
mod fresh_store_mixed_lineages;
#[path = "../frozen_reference_column.rs"]
mod frozen_reference_column;
#[path = "../gather_policy_double_ref.rs"]
mod gather_policy_double_ref;
#[path = "../held_rows.rs"]
mod held_rows;
#[path = "../history_permissions.rs"]
mod history_permissions;
#[path = "../history_policy_encoding.rs"]
mod history_policy_encoding;
#[path = "../history_reads.rs"]
mod history_reads;
#[path = "../history_truncation.rs"]
mod history_truncation;
#[path = "../host_tables.rs"]
mod host_tables;
#[path = "../include_live.rs"]
mod include_live;
#[path = "../inherits_from_policies.rs"]
mod inherits_from_policies;
#[path = "../inherits_from_refusals.rs"]
mod inherits_from_refusals;
#[path = "../kept_plans.rs"]
mod kept_plans;
#[path = "../large_value_answers.rs"]
mod large_value_answers;
#[path = "../large_value_append.rs"]
mod large_value_append;
#[path = "../large_value_chunk_store.rs"]
mod large_value_chunk_store;
#[path = "../large_value_keys.rs"]
mod large_value_keys;
#[path = "../large_value_read_scaling.rs"]
mod large_value_read_scaling;
#[path = "../large_value_streaming_create.rs"]
mod large_value_streaming_create;
#[path = "../large_value_subscription_scaling.rs"]
mod large_value_subscription_scaling;
#[path = "../large_value_sync.rs"]
mod large_value_sync;
#[path = "../large_value_tx_update.rs"]
mod large_value_tx_update;
#[path = "../large_values.rs"]
mod large_values;
#[path = "../late_enum_tags.rs"]
mod late_enum_tags;
#[path = "../latest_only_erasure.rs"]
mod latest_only_erasure;
#[path = "../latest_only_tables.rs"]
mod latest_only_tables;
#[cfg(feature = "e2ee-client")]
#[path = "../ledger_read_authority.rs"]
mod ledger_read_authority;
#[cfg(feature = "e2ee-client")]
#[path = "../ledger_read_authority_client_removals.rs"]
mod ledger_read_authority_client_removals;
#[cfg(feature = "e2ee-client")]
#[path = "../ledger_read_authority_downgrades.rs"]
mod ledger_read_authority_downgrades;
#[cfg(feature = "e2ee-client")]
#[path = "../ledger_read_authority_relay.rs"]
mod ledger_read_authority_relay;
#[cfg(feature = "e2ee-client")]
#[path = "../ledger_read_authority_removals.rs"]
mod ledger_read_authority_removals;
#[cfg(feature = "e2ee-client")]
#[path = "../ledger_read_own_writes_under_hold.rs"]
mod ledger_read_own_writes_under_hold;
#[path = "../link_identities.rs"]
mod link_identities;
#[path = "../local_first_first_load_gate.rs"]
mod local_first_first_load_gate;
#[path = "../local_first_server_wait.rs"]
mod local_first_server_wait;
#[path = "../managed_storage.rs"]
mod managed_storage;
#[path = "../many_own_writes.rs"]
mod many_own_writes;
#[path = "../maybe_conflicting.rs"]
mod maybe_conflicting;
#[path = "../merge_after_reopen.rs"]
mod merge_after_reopen;
#[path = "../mirrored_lens_defaults.rs"]
mod mirrored_lens_defaults;
#[path = "../missing_claim_snapshot_read.rs"]
mod missing_claim_snapshot_read;
#[path = "../mutation_admission.rs"]
mod mutation_admission;
#[path = "../negated_exists_policies.rs"]
mod negated_exists_policies;
#[path = "../nested_exists_outer_row.rs"]
mod nested_exists_outer_row;
#[path = "../nested_relation_reuse.rs"]
mod nested_relation_reuse;
#[path = "../one_time_reads_after_access_changes.rs"]
mod one_time_reads_after_access_changes;
#[path = "../open_long_lineage.rs"]
mod open_long_lineage;
#[path = "../order_by_unselected_column.rs"]
mod order_by_unselected_column;
#[path = "../ordered_window_through_cut.rs"]
mod ordered_window_through_cut;
#[path = "../parameterized_subscription_routing.rs"]
mod parameterized_subscription_routing;
#[path = "../past_rules.rs"]
mod past_rules;
#[path = "../pending_commit_reopen.rs"]
mod pending_commit_reopen;
#[path = "../pending_rebase_scope.rs"]
mod pending_rebase_scope;
#[path = "../pending_upload_rows.rs"]
mod pending_upload_rows;
#[path = "../permission_advice.rs"]
mod permission_advice;
#[path = "../policy_check_plans.rs"]
mod policy_check_plans;
#[path = "../policy_claim_coercion.rs"]
mod policy_claim_coercion;
#[path = "../policy_support_rows.rs"]
mod policy_support_rows;
#[path = "../pre_sync_writes.rs"]
mod pre_sync_writes;
#[path = "../prepared_claim_routing.rs"]
mod prepared_claim_routing;
#[path = "../provenance.rs"]
mod provenance;
#[path = "../purged_deletions.rs"]
mod purged_deletions;
#[path = "../read_pool.rs"]
mod read_pool;
#[path = "../recheck_policies.rs"]
mod recheck_policies;
#[path = "../recheck_queries.rs"]
mod recheck_queries;
#[path = "../recheck_sync.rs"]
mod recheck_sync;
#[path = "../reconnect_fanout.rs"]
mod reconnect_fanout;
#[path = "../rejected_retry_store.rs"]
mod rejected_retry_store;
#[path = "../related_rows_missing_claim.rs"]
mod related_rows_missing_claim;
#[path = "../relation_literal_types.rs"]
mod relation_literal_types;
#[path = "../relation_policies.rs"]
mod relation_policies;
#[path = "../relation_policy_validation.rs"]
mod relation_policy_validation;
#[path = "../relation_queries.rs"]
mod relation_queries;
#[path = "../relation_results.rs"]
mod relation_results;
#[path = "../relational_delete_retraction.rs"]
mod relational_delete_retraction;
#[path = "../relations_parity.rs"]
mod relations_parity;
#[path = "../relay_local_seqs.rs"]
mod relay_local_seqs;
#[path = "../relay_policy_subscriptions.rs"]
mod relay_policy_subscriptions;
#[path = "../relay_serves_on_arrival.rs"]
mod relay_serves_on_arrival;
#[path = "../relay_tick_missing_chunks.rs"]
mod relay_tick_missing_chunks;
#[path = "../relayed_read_refusal.rs"]
mod relayed_read_refusal;
#[path = "../remote_read_after_bulk_writes.rs"]
mod remote_read_after_bulk_writes;
#[path = "../reopened_admitted_versions.rs"]
mod reopened_admitted_versions;
#[path = "../repeated_reads_across_branches.rs"]
mod repeated_reads_across_branches;
#[path = "../repeated_window_reads.rs"]
mod repeated_window_reads;
#[path = "../replica_lost_tail.rs"]
mod replica_lost_tail;
#[path = "../required_relation_policies.rs"]
mod required_relation_policies;
#[path = "../resume_after_row_removal.rs"]
mod resume_after_row_removal;
#[path = "../resume_older_schema.rs"]
mod resume_older_schema;
#[path = "../row_erasure.rs"]
mod row_erasure;
#[path = "../row_removal_after_migration.rs"]
mod row_removal_after_migration;
#[path = "../same_id_then_restart.rs"]
mod same_id_then_restart;
#[path = "../same_version_bundles.rs"]
mod same_version_bundles;
#[path = "../schema_activation.rs"]
mod schema_activation;
#[path = "../schema_object_reads.rs"]
mod schema_object_reads;
#[path = "../schema_renames.rs"]
mod schema_renames;
#[path = "../serializable_gather.rs"]
mod serializable_gather;
#[path = "../serializable_relay.rs"]
mod serializable_relay;
#[path = "../serializable_sqlite.rs"]
mod serializable_sqlite;
#[path = "../serializable_stale_base.rs"]
mod serializable_stale_base;
#[path = "../serializable_sync.rs"]
mod serializable_sync;
#[path = "../serializable_windows.rs"]
mod serializable_windows;
#[path = "../server_store_reset.rs"]
mod server_store_reset;
#[path = "../session_claims_served.rs"]
mod session_claims_served;
#[path = "../session_policy_values.rs"]
mod session_policy_values;
#[path = "../session_read_claims.rs"]
mod session_read_claims;
#[path = "../session_reopened_reads.rs"]
mod session_reopened_reads;
#[path = "../session_write_checks.rs"]
mod session_write_checks;
#[path = "../session_write_claims.rs"]
mod session_write_claims;
#[path = "../shard_role.rs"]
mod shard_role;
#[path = "../sharding_version_ids.rs"]
mod sharding_version_ids;
#[path = "../shared_sqlite.rs"]
mod shared_sqlite;
#[path = "../sibling_builds.rs"]
mod sibling_builds;
#[path = "../slow_queries.rs"]
mod slow_queries;
#[path = "../snapshot_resume_versions.rs"]
mod snapshot_resume_versions;
#[path = "../snapshots.rs"]
mod snapshots;
#[path = "../staged_transaction_cancellation.rs"]
mod staged_transaction_cancellation;
#[path = "../storage_corpus.rs"]
mod storage_corpus;
#[path = "../storage_errors.rs"]
mod storage_errors;
#[path = "../stored_identities.rs"]
mod stored_identities;
#[path = "../streaming_transaction.rs"]
mod streaming_transaction;
#[path = "../streaming_upload_ownership.rs"]
mod streaming_upload_ownership;
#[path = "../structured_result_tree.rs"]
mod structured_result_tree;
#[path = "../subscription_backlog.rs"]
mod subscription_backlog;
#[path = "../subscription_cost.rs"]
mod subscription_cost;
#[path = "../subscription_scope_sharing.rs"]
mod subscription_scope_sharing;
#[path = "../sync_access_loss.rs"]
mod sync_access_loss;
#[path = "../sync_aggregates.rs"]
mod sync_aggregates;
#[path = "../sync_connection_settled.rs"]
mod sync_connection_settled;
#[path = "../sync_debug_log.rs"]
mod sync_debug_log;
#[path = "../sync_differential.rs"]
mod sync_differential;
#[path = "../sync_echo.rs"]
mod sync_echo;
#[path = "../sync_frame_bounds.rs"]
mod sync_frame_bounds;
#[path = "../sync_gather.rs"]
mod sync_gather;
#[path = "../sync_join.rs"]
mod sync_join;
#[path = "../sync_read_state.rs"]
mod sync_read_state;
#[path = "../sync_resume.rs"]
mod sync_resume;
#[path = "../sync_sessions.rs"]
mod sync_sessions;
#[path = "../sync_support.rs"]
mod sync_support;
#[path = "../sync_support_access.rs"]
mod sync_support_access;
#[path = "../sync_unread_delete.rs"]
mod sync_unread_delete;
#[path = "../sync_untrusted_clients.rs"]
mod sync_untrusted_clients;
#[path = "../sync_wire_corpus.rs"]
mod sync_wire_corpus;
#[path = "../sync_write_only.rs"]
mod sync_write_only;
#[path = "../system_only_policy_nodes.rs"]
mod system_only_policy_nodes;
#[path = "../system_policies.rs"]
mod system_policies;
#[path = "../system_table_joins.rs"]
mod system_table_joins;
#[path = "../system_table_row_id_joins.rs"]
mod system_table_row_id_joins;
#[path = "../system_table_upgrade.rs"]
mod system_table_upgrade;
#[path = "../text_affix_predicates.rs"]
mod text_affix_predicates;
#[path = "../text_merge.rs"]
mod text_merge;
#[path = "../text_merge_fn_pinning.rs"]
mod text_merge_fn_pinning;
#[path = "../text_merge_two_tabs.rs"]
mod text_merge_two_tabs;
#[path = "../text_splices.rs"]
mod text_splices;
#[path = "../thin_origin_entry_ages.rs"]
mod thin_origin_entry_ages;
#[path = "../thin_origin_writes.rs"]
mod thin_origin_writes;
#[path = "../thin_transactions.rs"]
mod thin_transactions;
#[path = "../time_travel.rs"]
mod time_travel;
#[path = "../transaction_commit_kind.rs"]
mod transaction_commit_kind;
#[path = "../transaction_handles.rs"]
mod transaction_handles;
#[path = "../transaction_policy_exists.rs"]
mod transaction_policy_exists;
#[path = "../transaction_read_tiers.rs"]
mod transaction_read_tiers;
#[path = "../union_queries.rs"]
mod union_queries;
#[path = "../unit_using_evidence.rs"]
mod unit_using_evidence;
#[path = "../unsupported_json_schemas.rs"]
mod unsupported_json_schemas;
#[path = "../uuid_page_probe.rs"]
mod uuid_page_probe;
#[path = "../write_check_evidence.rs"]
mod write_check_evidence;
#[path = "../write_receipt_owner.rs"]
mod write_receipt_owner;

#[path = "../transaction_read_prefix.rs"]
mod transaction_read_prefix;

#[path = "../listed_view_required_relations.rs"]
mod listed_view_required_relations;

#[path = "../waiting_large_values.rs"]
mod waiting_large_values;

#[path = "../relay_inserts_sent_twice.rs"]
mod relay_inserts_sent_twice;

#[path = "../relay_missing_edits.rs"]
mod relay_missing_edits;

#[path = "../relay_missing_rows.rs"]
mod relay_missing_rows;

#[path = "../relay_missing_rows_long_values.rs"]
mod relay_missing_rows_long_values;

#[path = "../relay_missing_rows_settle.rs"]
mod relay_missing_rows_settle;

#[path = "../relay_missing_rows_branches.rs"]
mod relay_missing_rows_branches;

#[path = "../relay_missing_rows_identity.rs"]
mod relay_missing_rows_identity;

#[path = "../relayed_writes_of_unheld_rows.rs"]
mod relayed_writes_of_unheld_rows;

#[path = "../text_kept_until_saved.rs"]
mod text_kept_until_saved;

#[path = "../relay_passes_edits_on.rs"]
mod relay_passes_edits_on;

#[path = "../offline_edits_after_restart.rs"]
mod offline_edits_after_restart;
