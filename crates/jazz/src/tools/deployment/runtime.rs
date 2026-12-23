//! Plan a deployment's admission into the store's catalogue, without applying it.
use super::*;
use crate::catalogue::{CatalogueChange, CataloguePut, CatalogueRows};
use crate::ids::SchemaVersionId;
use crate::protocol::MigrationLens;

/// The change that applies `prepared` to a store holding `stored`: `put`
/// (the deployment's new rows) and every version the store has not
/// admitted yet in lineage order with the lenses into it, the target among
/// them so sessions pinned to its bundle can write by it. Nothing becomes
/// current. Admitted versions are immutable: a new lens into one needs a
/// new convergent target instead.
pub fn prepare_catalogue_change(
    prepared: &PreparedDeployment,
    stored: &CatalogueRows,
    put: CataloguePut,
) -> Result<CatalogueChange, String> {
    let compiled = prepared
        .schemas
        .iter()
        .map(|schema| JazzSchema::new(schema).map_err(|error| error.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    let hashes = prepared
        .schemas
        .iter()
        .map(SchemaHash::compute)
        .zip(compiled.iter())
        .collect::<HashMap<_, _>>();
    // Defaults and indexes share runtime identity, while public content hashes
    // retain the exact definition. They must not admit one version twice.
    let mut seen = BTreeSet::new();
    let versions = compiled
        .iter()
        .filter(|schema| seen.insert(schema.version_id()))
        .collect::<Vec<_>>();
    let mut incoming = BTreeMap::<SchemaVersionId, Vec<(SchemaVersionId, MigrationLens)>>::new();
    for migration in &prepared.migrations {
        let source = hashes[&migration.source_hash];
        let target = hashes[&migration.target_hash];
        if source.version_id() == target.version_id() {
            continue;
        }
        let lens = compile_lens(migration, source.public_schema(), target.public_schema())
            .map_err(|error| error.to_string())?;
        incoming
            .entry(target.version_id())
            .or_default()
            .push((source.version_id(), lens));
    }
    let roots = versions
        .iter()
        .filter(|schema| !incoming.contains_key(&schema.version_id()))
        .collect::<Vec<_>>();
    let [root] = roots[..] else {
        return Err("deployment must have exactly one genesis schema".into());
    };

    let version_of = |schema: &Schema| {
        JazzSchema::new(schema)
            .map(|schema| schema.version_id())
            .map_err(|error| error.to_string())
    };
    let admitted = stored
        .schemas
        .iter()
        .filter_map(|schema| schema.version)
        .collect::<BTreeSet<_>>();
    // Errors name versions by the short hashes `jazz-tools` prints.
    let stored_hash = |id: &SchemaVersionId| {
        stored
            .schemas
            .iter()
            .find(|schema| schema.version == Some(*id))
            .map(|schema| schema.hash.to_hex()[..12].to_owned())
            .unwrap_or_else(|| uuid::Uuid::from_bytes(*id.as_bytes()).to_string())
    };
    if let Some(omitted) = admitted
        .iter()
        .find(|id| !versions.iter().any(|schema| schema.version_id() == **id))
    {
        return Err(format!(
            "deployment cannot omit a runtime schema: the store already holds schema {}, which the \
             app's migrations don't include. The app ships no migration from it, as with \
             `defineApp(schema, {{ migrations: \"none\" }})` or a migrations/index.ts that misses \
             it. If its files were deleted from migrations/, restore them from version control. \
             Otherwise snapshot that version and migrate from it: `npx jazz-tools migrations create` \
             (see https://jazz.tools/docs/schemas/migrations)",
            stored_hash(omitted)
        ));
    }
    let stored_versions = stored
        .schemas
        .iter()
        .map(|schema| Ok((schema.hash, version_of(&schema.schema)?)))
        .collect::<Result<HashMap<_, _>, String>>()?;
    let mut targets = BTreeSet::new();
    for lens in &stored.lenses {
        if let (Some(source), Some(target)) = (
            stored_versions.get(&lens.source),
            stored_versions.get(&lens.target),
        ) && source != target
        {
            targets.insert(*target);
        }
    }
    let stored_roots = admitted
        .iter()
        .filter(|id| !targets.contains(id))
        .collect::<Vec<_>>();
    if !admitted.is_empty() && stored_roots != [&root.version_id()] {
        let root_hash = hashes
            .iter()
            .find(|(_, schema)| schema.version_id() == root.version_id())
            .map(|(hash, _)| hash.to_hex()[..12].to_owned())
            .unwrap_or_else(|| uuid::Uuid::from_bytes(*root.version_id().as_bytes()).to_string());
        let store_first = stored_roots
            .iter()
            .map(|id| stored_hash(id))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(format!(
            "deployment cannot replace the runtime genesis schema: this store's history starts at \
             schema {store_first}, but the app's migrations start at {root_hash}. A store can't \
             take another first version. Either start the app's history at {store_first} \
             (snapshot that version, then `npx jazz-tools migrations create` from it), or open \
             the app on a fresh store (this one keeps its rows). Starting a store \
             under `{{ migrations: \"none\" }}` and adding migrations later leads here \
             (see https://jazz.tools/docs/schemas/migrations)"
        ));
    }
    // The stored lenses, compiled, by version edge: another hash of an
    // admitted predecessor (defaults and indexes do not change the version)
    // is the same edge, and must carry the same lens.
    let stored_schemas = stored
        .schemas
        .iter()
        .map(|schema| (schema.hash, &schema.schema))
        .collect::<HashMap<_, _>>();
    let mut known = BTreeMap::<(SchemaVersionId, SchemaVersionId), Vec<MigrationLens>>::new();
    for lens in &stored.lenses {
        let (Some(source), Some(target)) = (
            stored_schemas.get(&lens.source),
            stored_schemas.get(&lens.target),
        ) else {
            continue;
        };
        let edge = (stored_versions[&lens.source], stored_versions[&lens.target]);
        if edge.0 == edge.1 {
            continue;
        }
        let compiled = compile_lens(
            &Lens::new(lens.source, lens.target, lens.forward.clone()),
            source,
            target,
        )
        .map_err(|error| format!("stored lens {} -> {}: {error}", lens.source, lens.target))?;
        known.entry(edge).or_default().push(compiled);
    }

    let lenses_into = |id: SchemaVersionId| {
        let mut lenses = incoming
            .get(&id)
            .into_iter()
            .flatten()
            .map(|(_, lens)| lens.clone())
            .collect::<Vec<_>>();
        lenses.sort_by_key(|lens| lens.source());
        lenses.dedup();
        lenses
    };
    let sent = prepared
        .sent
        .iter()
        .map(|(from, to)| (hashes[from].version_id(), hashes[to].version_id()))
        .collect::<BTreeSet<_>>();
    let mut admit = Vec::new();
    for schema in versions
        .iter()
        .filter(|schema| schema.version_id() != root.version_id())
    {
        let id = schema.version_id();
        if admitted.contains(&id) {
            for (source, lens) in &incoming[&id] {
                let Some(stored) = known.get(&(*source, id)) else {
                    let target = stored_hash(&id);
                    let names = |sources: &[SchemaVersionId]| {
                        let mut names = sources
                            .iter()
                            .map(|from| format!("{}-{target}", stored_hash(from)))
                            .collect::<Vec<_>>();
                        names.sort();
                        names.join(", ")
                    };
                    let (shipped, missing): (Vec<_>, Vec<_>) = known
                        .keys()
                        .filter(|(_, to)| *to == id)
                        .map(|(from, _)| *from)
                        .partition(|from| sent.contains(&(*from, id)));
                    let migrations = names(&[shipped, missing.clone()].concat());
                    let other = versions
                        .iter()
                        .find(|schema| schema.version_id() == *source)
                        .map(|schema| SchemaHash::compute(schema.public_schema()).to_string())
                        .map_or_else(|| stored_hash(source), |hash| hash[..12].to_owned());
                    // With the store's migrations in the app, no file is missing: two
                    // branches led to the same version.
                    let advice = if missing.is_empty() {
                        "Publish a new convergent target".to_owned()
                    } else {
                        format!(
                            "If the file in migrations/ whose name ends with {} was deleted, \
                             restore it and every other file deleted from migrations/ and its \
                             snapshots from version control, and remove the one that ends with \
                             {other}-{target}. Otherwise publish a new convergent target",
                            names(&missing)
                        )
                    };
                    return Err(format!(
                        "schema {target} is already published with different predecessors: this \
                         store has the migration {migrations}, and the app has {other}-{target}. \
                         {advice}"
                    ));
                };
                if !stored.contains(lens) {
                    return Err(format!(
                        "schema {} is already published with a different lens from that predecessor; publish a new convergent target",
                        SchemaHash::compute(schema.public_schema())
                    ));
                }
            }
            continue;
        }
        admit.push(((*schema).clone(), lenses_into(id)));
    }
    // The loop skips the genesis: a target that is the genesis of a store
    // that has not admitted it yet is admitted here.
    let target = &prepared.active_schema;
    if !stored
        .schemas
        .iter()
        .any(|schema| schema.version == Some(target.version_id()))
        && admit
            .iter()
            .all(|(schema, _)| schema.version_id() != target.version_id())
    {
        admit.push((target.clone(), lenses_into(target.version_id())));
    } else {
        // A target that is another hash of an admitted version (it changes
        // only defaults or indexes) adds no version, but its bundle selects
        // it: it is admitted too, with no lens (its version's lenses are
        // admitted already), so the store builds its indexes and keeps its
        // definition. Once its row is stored and its version admitted, it is
        // not admitted again: `n` stays `NULL` on such a row (it belongs to
        // the hash first admitted as the version), and admitting resets
        // every session.
        let hash = SchemaHash::compute(target.public_schema());
        let recorded = admitted.contains(&target.version_id())
            && stored.schemas.iter().any(|schema| schema.hash == hash);
        let admitting = admit
            .iter()
            .any(|(schema, _)| SchemaHash::compute(schema.public_schema()) == hash);
        if !recorded && !admitting {
            admit.push((target.clone(), Vec::new()));
        }
    }
    Ok(CatalogueChange { put, admit })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalogue::{CatalogueLens, CatalogueSchema};
    use crate::tools::public_schema::{ColumnType, SchemaBuilder, TableSchema};
    use crate::tools::schema_lens::{LensOp, LensTransform};

    fn notes(extra: Option<&str>, indexed: bool) -> Schema {
        let mut table = TableSchema::builder("notes").column("title", ColumnType::Text);
        if let Some(column) = extra {
            table = table.column(column, ColumnType::Text);
        }
        if indexed {
            table = table.index_only(["title"]);
        }
        SchemaBuilder::new().table(table).build()
    }

    fn adds_a(default: &str) -> LensTransform {
        LensTransform::with_ops(vec![LensOp::AddColumn {
            table: "notes".into(),
            column: "a".into(),
            column_type: ColumnType::Text,
            default: Value::Text(default.into()),
        }])
    }

    /// A store that admitted `a -> b`, and a deployment that also brings
    /// `indexed -> b` (`indexed` is another hash of `a`'s version) adding `a`
    /// with `default`.
    fn redeploy_from_an_equivalent_hash(default: &str) -> Result<CatalogueChange, String> {
        let (a, b, indexed) = (
            notes(None, false),
            notes(Some("a"), false),
            notes(None, true),
        );
        let hash = SchemaHash::compute;
        let admitted = |schema: &Schema, n: u64| CatalogueSchema {
            hash: hash(schema),
            admitted: Some(n),
            version: Some(JazzSchema::new(schema).unwrap().version_id()),
            published_at: Some(1),
            schema: schema.clone(),
        };
        let stored = CatalogueRows {
            schemas: vec![admitted(&a, 0), admitted(&b, 1)],
            lenses: vec![CatalogueLens {
                source: hash(&a),
                target: hash(&b),
                published_at: 1,
                forward: adds_a("default"),
            }],
            permissions: Vec::new(),
            bundles: Vec::new(),
        };
        let prepared = PreparedDeployment {
            schemas: vec![a.clone(), b.clone(), indexed.clone()],
            migrations: vec![
                Lens::new(hash(&a), hash(&b), adds_a("default")),
                Lens::new(hash(&indexed), hash(&b), adds_a(default)),
            ],
            active_schema: JazzSchema::new(&b).unwrap(),
            sent: Vec::new(),
        };
        prepare_catalogue_change(&prepared, &stored, CataloguePut::default())
    }

    /// A store that admitted `notes(title)`, and a deployment whose target
    /// is `notes(title)` with an index (another hash of that version).
    fn index_only_redeploy(indexed_admitted: bool) -> CatalogueChange {
        let (a, indexed) = (notes(None, false), notes(None, true));
        let hash = SchemaHash::compute;
        let version = JazzSchema::new(&a).unwrap().version_id();
        let row = |schema: &Schema, admitted: Option<u64>| CatalogueSchema {
            hash: hash(schema),
            admitted,
            version: admitted.map(|_| version),
            published_at: Some(1),
            schema: schema.clone(),
        };
        let mut schemas = vec![row(&a, Some(0))];
        if indexed_admitted {
            // As the store records it: `n` stays with `a`, the hash first
            // admitted as the version.
            schemas.push(row(&indexed, None));
        }
        let stored = CatalogueRows {
            schemas,
            lenses: Vec::new(),
            permissions: Vec::new(),
            bundles: Vec::new(),
        };
        let prepared = PreparedDeployment {
            schemas: vec![a.clone(), indexed.clone()],
            migrations: vec![Lens::new(
                hash(&a),
                hash(&indexed),
                LensTransform::with_ops(Vec::new()),
            )],
            active_schema: JazzSchema::new(&indexed).unwrap(),
            sent: Vec::new(),
        };
        prepare_catalogue_change(&prepared, &stored, CataloguePut::default()).unwrap()
    }

    #[test]
    fn an_index_only_target_is_admitted_without_lenses() {
        let change = index_only_redeploy(false);
        let [(schema, lenses)] = &change.admit[..] else {
            panic!("one admission: {:?}", change.admit.len());
        };
        assert_eq!(
            SchemaHash::compute(schema.public_schema()),
            SchemaHash::compute(&notes(None, true))
        );
        assert!(lenses.is_empty());
    }

    #[test]
    fn a_target_admitted_by_its_own_hash_is_not_admitted_again() {
        assert!(index_only_redeploy(true).admit.is_empty());
    }

    #[test]
    fn an_equal_lens_from_an_equivalent_predecessor_hash_is_accepted() {
        redeploy_from_an_equivalent_hash("default").unwrap();
    }

    #[test]
    fn a_different_lens_from_an_equivalent_predecessor_hash_is_refused() {
        let error = redeploy_from_an_equivalent_hash("other").unwrap_err();
        assert!(
            error.contains("different lens from that predecessor"),
            "{error}"
        );
    }

    /// A store that admitted `stored` (in order, each the next one's lens
    /// target), and a deployment of `deployed` with `a -> b` between them.
    fn deploy_onto(stored: &[&Schema], deployed: &[&Schema]) -> Result<CatalogueChange, String> {
        let hash = SchemaHash::compute;
        let rows = CatalogueRows {
            schemas: stored
                .iter()
                .enumerate()
                .map(|(n, schema)| CatalogueSchema {
                    hash: hash(schema),
                    admitted: Some(n as u64),
                    version: Some(JazzSchema::new(schema).unwrap().version_id()),
                    published_at: Some(1),
                    schema: (*schema).clone(),
                })
                .collect(),
            lenses: Vec::new(),
            permissions: Vec::new(),
            bundles: Vec::new(),
        };
        let migrations = deployed
            .windows(2)
            .map(|pair| Lens::new(hash(pair[0]), hash(pair[1]), adds_a("")))
            .collect();
        let prepared = PreparedDeployment {
            schemas: deployed.iter().map(|schema| (*schema).clone()).collect(),
            migrations,
            active_schema: JazzSchema::new(deployed.last().unwrap()).unwrap(),
            sent: Vec::new(),
        };
        prepare_catalogue_change(&prepared, &rows, CataloguePut::default())
    }

    fn short(schema: &Schema) -> String {
        SchemaHash::compute(schema).to_hex()[..12].to_owned()
    }

    /// #5053: a store that started at `b` (an app on `{ migrations: "none" }`)
    /// refuses the app's real history `a -> b`, naming both first versions by
    /// the short hashes `jazz-tools` prints, and the ways out.
    #[test]
    fn a_store_that_started_elsewhere_names_both_first_versions() {
        let (a, b) = (notes(None, false), notes(Some("a"), false));
        let error = deploy_onto(&[&b], &[&a, &b]).unwrap_err();
        assert!(
            error.contains(&format!(
                "this store's history starts at schema {}, but the app's migrations start at {}",
                short(&b),
                short(&a)
            )),
            "{error}"
        );
        assert!(
            error.contains("npx jazz-tools migrations create"),
            "{error}"
        );
        assert!(!error.contains("not supported yet"), "{error}");
    }

    /// #5053: a deployment that leaves out a version the store runs names it
    /// and how to migrate from it.
    #[test]
    fn a_deployment_omitting_a_stored_version_names_it() {
        let (a, b) = (notes(None, false), notes(Some("a"), false));
        let error = deploy_onto(&[&a], &[&b]).unwrap_err();
        assert!(
            error.contains(&format!(
                "the store already holds schema {}, which the app's migrations don't include",
                short(&a)
            )),
            "{error}"
        );
        assert!(
            error.contains("npx jazz-tools migrations create"),
            "{error}"
        );
    }
}
