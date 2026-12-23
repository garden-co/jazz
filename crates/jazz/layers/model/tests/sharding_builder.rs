use jazz_model::model::public_schema::{
    ColumnType, SchemaBuilder, ShardingRule, TableSchemaBuilder,
};

/// Alice receives a schema error before deployment. Test the builder directly
/// because invalid declarations never reach a runtime client.
#[test]
fn routing_requires_one_required_reference_to_a_root() {
    let tasks = TableSchemaBuilder::new("tasks");
    let teams = TableSchemaBuilder::new("teams").column("name", ColumnType::Text);
    for invalid in [
        tasks.clone(),
        tasks.clone().column("team", ColumnType::Uuid),
        tasks.clone().array_fk_column("team", "teams"),
        tasks.clone().nullable_fk_column("team", "teams"),
    ] {
        let error = SchemaBuilder::new()
            .table(invalid.routed_by("team"))
            .table(teams.clone().root())
            .try_build()
            .unwrap_err();
        assert!(error.to_string().contains("$.tasks.sharding"));
        assert!(error.message().contains("non-null UUID"));
    }
    let routed = tasks.fk_column("team", "teams").routed_by("team");
    let error = SchemaBuilder::new()
        .table(routed.clone())
        .table(teams.clone())
        .try_build()
        .unwrap_err();
    assert!(error.message().contains("must be declared as a root"));
    for duplicate in [
        teams.clone().root().root(),
        teams.root().routed_by("team"),
        routed.sharding(ShardingRule::Root),
    ] {
        assert!(
            duplicate
                .try_build()
                .unwrap_err()
                .message()
                .contains("only once")
        );
    }
}
