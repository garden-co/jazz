//! Each app under `tests/apps/` generates byte-stable bindings, committed
//! beside its `jazz.app.json`. `JAZZ_UPDATE_FIXTURES=1` rewrites them after
//! an intended change.

use std::path::PathBuf;

use jazz_codegen::{App, Lang, bindings, generate};

fn apps() -> Vec<PathBuf> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/apps");
    let mut apps: Vec<PathBuf> = std::fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.join("jazz.app.json").exists())
        .collect();
    apps.sort();
    apps
}

#[test]
fn every_app_generates_its_committed_typescript_byte_for_byte() {
    let apps = apps();
    assert!(apps.len() >= 3, "{apps:?}");
    for dir in apps {
        let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
        let generated = generate(Lang::TypeScript, &app_json)
            .unwrap_or_else(|error| panic!("{}: {error}", dir.display()));
        // Generating twice gives the same bytes.
        assert_eq!(generated, generate(Lang::TypeScript, &app_json).unwrap());
        let path = dir.join(jazz_codegen::ts::FILE);
        if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
            std::fs::write(&path, &generated).unwrap();
            continue;
        }
        let committed = std::fs::read_to_string(&path).unwrap_or_else(|_| {
            panic!(
                "{} is missing; run with JAZZ_UPDATE_FIXTURES=1",
                path.display()
            )
        });
        assert_eq!(
            generated,
            committed,
            "{} differs from what the generator writes",
            path.display()
        );
    }
}

/// The Effect Schemas companion, likewise: `jazz.effect.generated.ts`.
#[test]
fn every_app_generates_its_committed_effect_schemas_byte_for_byte() {
    for dir in apps() {
        let app = App::load(&std::fs::read(dir.join("jazz.app.json")).unwrap()).unwrap();
        let generated = jazz_codegen::effect::generate(&app)
            .unwrap_or_else(|error| panic!("{}: {error}", dir.display()));
        let path = dir.join(jazz_codegen::effect::FILE);
        if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
            std::fs::write(&path, &generated).unwrap();
            continue;
        }
        let committed = std::fs::read_to_string(&path).unwrap_or_else(|_| {
            panic!(
                "{} is missing; run with JAZZ_UPDATE_FIXTURES=1",
                path.display()
            )
        });
        assert_eq!(
            generated,
            committed,
            "{} differs from what the generator writes",
            path.display()
        );
        assert_eq!(
            jazz_codegen::effect::staleness(&app, Some(&committed)),
            None
        );
    }
}

#[test]
fn committed_bindings_read_back_and_fit_their_app() {
    for dir in apps() {
        let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
        let app = App::load(&app_json).unwrap();
        let generated = generate(Lang::TypeScript, &app_json).unwrap();
        let recorded = bindings::read(Lang::TypeScript, &generated).unwrap();
        assert_eq!(recorded.source, app.source);
        assert_eq!(recorded.current, app.compiled.current);
        assert_eq!(
            bindings::staleness(&app, Lang::TypeScript, Some(&generated)).unwrap(),
            None
        );
    }
}

#[test]
fn the_embedded_schema_is_what_load_client_lowers() {
    use jazz::tools::deployment::artifact::{self, json};
    for dir in apps() {
        let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
        let options =
            json::parse(jazz_codegen::compile_app(&app_json).unwrap().as_bytes()).unwrap();
        let schema = json::print(options.get("schema").unwrap());
        let from_bindings =
            jazz::tools::deployment::published::lowered_client_migrations(Some(schema.as_bytes()))
                .unwrap();
        let from_file = artifact::load_client(&app_json).unwrap();
        assert_eq!(
            format!("{:?}", from_bindings.schemas),
            format!("{:?}", from_file.schemas),
            "{}",
            dir.display()
        );
        assert_eq!(
            format!("{:?}", from_bindings.lenses),
            format!("{:?}", from_file.lenses),
            "{}",
            dir.display()
        );
    }
}

#[test]
fn a_loaded_app_keeps_its_file_text_as_its_source_hashes_it() {
    let unix = b"{\n  \"format\": 1,\n  \"tables\": { \"t\": { \"columns\": { \"a\": \"string\" } } }\n}\n";
    let windows = String::from_utf8_lossy(unix).replace('\n', "\r\n");
    let (a, b) = (
        App::load(unix).unwrap(),
        App::load(windows.as_bytes()).unwrap(),
    );
    assert_eq!(a.file, String::from_utf8_lossy(unix));
    assert_eq!(a.file, b.file);
    assert_eq!(a.source, b.source);
}

#[test]
fn type_names_may_shadow_globals_the_module_never_uses() {
    let app = |table: &str| {
        format!(
            r#"{{ "format": 1, "tables": {{ "{table}": {{ "columns": {{ "at": "timestamp" }} }} }} }}"#
        )
    };
    let generated = generate(Lang::TypeScript, app("records").as_bytes()).unwrap();
    assert!(generated.contains("export type Record = {"), "{generated}");
    assert!(
        !generated.contains("Record<"),
        "the module must not use the global Record"
    );
    // `Date` is a type the module uses itself.
    let error = generate(Lang::TypeScript, app("dates").as_bytes()).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("table `dates` would be the TypeScript type `Date`"),
        "{error}"
    );
}

#[test]
fn bindings_read_back_after_a_formatter_and_regenerate_when_unreadable() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/apps/tasks");
    let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
    let app = App::load(&app_json).unwrap();
    let generated = generate(Lang::TypeScript, &app_json).unwrap();
    // A BOM, CRLF, tabs and bare keys, as editors and formatters leave them.
    let reformatted = format!(
        "\u{feff}{}",
        generated
            .replace("  \"source\": ", "\tsource: ")
            .replace("  \"schema\": ", "\tschema:  ")
            .replace("  \"relations\": ", "\trelations: ")
            .replace('\n', "\r\n")
    );
    let recorded = bindings::read(Lang::TypeScript, &reformatted).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(recorded.source, app.source);
    assert_eq!(
        bindings::staleness(&app, Lang::TypeScript, Some(&reformatted)).unwrap(),
        None
    );
    // Bindings that can't be read are stale, not an error.
    let mangled = generated.replace("\"schema\": {", "\"schema\": {{");
    assert!(matches!(
        bindings::staleness(&app, Lang::TypeScript, Some(&mangled)).unwrap(),
        Some(bindings::Staleness::Unreadable(_))
    ));
}

#[test]
fn a_backend_with_only_the_bindings_loads_what_the_files_load() {
    use jazz::tools::deployment::artifact;
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/apps/chat-react");
    let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
    let permissions = std::fs::read(dir.join("jazz.permissions.json")).unwrap();
    let options = jazz_codegen::compile_app(&app_json).unwrap();
    let from_bindings =
        artifact::load_backend(options.as_bytes(), &permissions).unwrap_or_else(|e| panic!("{e}"));
    let from_files = artifact::load(&app_json, &permissions).unwrap();
    assert_eq!(from_bindings.bundle(), from_files.bundle());
    assert_eq!(from_bindings.permissions(), from_files.permissions());
    assert_eq!(
        from_bindings.deployment_body(false),
        from_files.deployment_body(false)
    );
}

/// Go bindings for each app Go can bind, committed as
/// `jazzapp/jazz_app.go` beside its `jazz.app.json`; the others are
/// refused as unsupported (computed fields, transforms).
#[test]
fn every_go_app_generates_its_committed_go_byte_for_byte() {
    let mut generated_any = 0;
    for dir in apps().into_iter().chain(go_apps()) {
        let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
        let path = dir.join(jazz_codegen::go::FILE);
        let generated = match generate(Lang::Go, &app_json) {
            Ok(generated) => generated,
            Err(error) => {
                assert!(error.is_unsupported(), "{}: {error}", dir.display());
                assert!(!path.exists(), "{}: refused, yet committed", dir.display());
                continue;
            }
        };
        generated_any += 1;
        assert_eq!(generated, generate(Lang::Go, &app_json).unwrap());
        let app = App::load(&app_json).unwrap();
        let recorded = bindings::read(Lang::Go, &generated).unwrap();
        assert_eq!(recorded.source, app.source);
        assert_eq!(recorded.current, app.compiled.current);
        assert_eq!(
            bindings::staleness(&app, Lang::Go, Some(&generated)).unwrap(),
            None
        );
        if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, &generated).unwrap();
            continue;
        }
        let committed = std::fs::read_to_string(&path).unwrap_or_else(|_| {
            panic!(
                "{} is missing; run with JAZZ_UPDATE_FIXTURES=1",
                path.display()
            )
        });
        assert_eq!(generated, committed, "{} differs", path.display());
    }
    assert!(generated_any >= 3);
}

#[test]
fn go_bindings_read_back_backquotes() {
    // A backquote in the file survives the raw string it is embedded in.
    let app_json = "{ \"format\": 1, \"tables\": { \"notes\": { \"columns\": { \"body\": { \"enum\": [\"a`b\", \"c\"] } } } } }\n";
    let generated = generate(Lang::Go, app_json.as_bytes()).unwrap();
    let app = App::load(app_json.as_bytes()).unwrap();
    assert_eq!(
        bindings::read(Lang::Go, &generated).unwrap().source,
        app.source
    );
    assert!(generated.contains("NoteBodyAB"), "{generated}");
    // An edited `App` is caught.
    let edited = generated.replace("\"c\"", "\"d\"");
    assert!(bindings::read(Lang::Go, &edited).is_err());
}

/// Go-only apps (what the other back ends refuse, such as tables named
/// `strings`), whose bindings CI also runs `go vet` on.
fn go_apps() -> Vec<PathBuf> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/go-apps");
    let mut apps: Vec<PathBuf> = std::fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.join("jazz.app.json").exists())
        .collect();
    apps.sort();
    apps
}

/// Names that look like the bindings' own (`source`, `app`, `open`) or a
/// Go builtin or import (`string`, `error`, `json`, `context`) are fields
/// and types of their own, and the bindings still read back.
#[test]
fn go_names_never_shadow_the_bindings_or_go() {
    let generated = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/go-apps/names/jazzapp/jazz_app.go"),
    )
    .unwrap();
    for expected in [
        "type String struct {",
        "\tSource string `json:\"source\"`",
        "\tApp    string `json:\"app\"`",
        "type Error struct {",
        "\tJSON    *json.RawMessage `json:\"json\"`",
        "\tErrorLevel1          ErrorLevel = \"1\"",
        "\tAt   jazz.Timestamp `json:\"at\"`",
        "\tBig  jazz.BigInt    `json:\"big\"`",
        "var Strings = stringsTable{",
        "var ActivityTable = activityTable{",
    ] {
        assert!(generated.contains(expected), "{expected:?} in\n{generated}");
    }
    let refused = |app_json: &str, name: &str| {
        let error = generate(Lang::Go, app_json.as_bytes()).unwrap_err();
        assert!(
            error.is_unsupported() && error.to_string().contains(name),
            "{error}"
        );
    };
    // A table whose row would be one of the bindings' own names.
    refused(
        r#"{ "format": 1, "tables": { "apps": { "columns": { "a": "string" } } } }"#,
        "`App`",
    );
    // A column whose Go name is a patch's or a table value's method.
    refused(
        r#"{ "format": 1, "tables": { "notes": { "columns": { "marshalJSON": "string" } } } }"#,
        "`MarshalJSON`",
    );
    refused(
        r#"{ "format": 1, "tables": { "notes": { "columns": { "query": "string" } } } }"#,
        "`Query`",
    );
}

#[test]
fn go_is_a_language_the_cli_selects() {
    assert_eq!(Lang::parse("go").unwrap(), Lang::Go);
    assert!(Lang::ALL.contains(&Lang::Go));
    assert_eq!(Lang::Go.marker(), "go.mod");
}

/// Blood bindings for each app Blood can bind, committed as
/// `jazz_app.blood` beside its `jazz.app.json`; the others are refused as
/// unsupported.
#[test]
fn every_blood_app_generates_its_committed_blood_byte_for_byte() {
    let mut bound = Vec::new();
    let types = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/blood-apps/types");
    for dir in apps().into_iter().chain([types]) {
        let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
        let path = dir.join(jazz_codegen::blood::FILE);
        let generated = match generate(Lang::Blood, &app_json) {
            Ok(generated) => generated,
            Err(error) => {
                assert!(error.is_unsupported(), "{}: {error}", dir.display());
                assert!(!path.exists(), "{}: refused, yet committed", dir.display());
                continue;
            }
        };
        bound.push(dir.file_name().unwrap().to_str().unwrap().to_owned());
        assert_eq!(generated, generate(Lang::Blood, &app_json).unwrap());
        let app = App::load(&app_json).unwrap();
        for text in [generated.clone(), generated.replace('\n', "\r\n")] {
            let recorded = bindings::read(Lang::Blood, &text).unwrap();
            assert_eq!(recorded.source, app.source);
            assert_eq!(recorded.current, app.compiled.current);
            assert_eq!(recorded.format, Lang::Blood.format());
            assert_eq!(
                bindings::staleness(&app, Lang::Blood, Some(&text)).unwrap(),
                None
            );
        }
        if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
            std::fs::write(&path, &generated).unwrap();
            continue;
        }
        let committed = std::fs::read_to_string(&path).unwrap_or_else(|_| {
            panic!(
                "{} is missing; run with JAZZ_UPDATE_FIXTURES=1",
                path.display()
            )
        });
        assert_eq!(generated, committed, "{} differs", path.display());
    }
    assert_eq!(bound, ["chat-react", "notes", "types"]);
}

/// The file may hold what ends a raw string or starts an interpolation.
#[test]
fn blood_bindings_read_back_quotes_hashes_and_dollars() {
    let app_json = r###"{ "format": 1, "tables": { "notes": { "columns": { "body": { "enum": ["a", "$b", "#c", "d\"##e"] } } } } }"###;
    let generated = generate(Lang::Blood, app_json.as_bytes()).unwrap();
    let app = App::load(app_json.as_bytes()).unwrap();
    let recorded = bindings::read(Lang::Blood, &generated).unwrap();
    assert_eq!(recorded.source, app.source);
    assert!(
        generated.contains(r#"@std.Json(rename: "$$b") B"#),
        "{generated}"
    );
    assert!(
        generated.contains(r###"@std.Json(rename: "d\"##e") DE"###),
        "{generated}"
    );
    // An edited `APP` is caught, and so is a file that isn't the generator's.
    let edited = generated.replacen("\"notes\"", "\"memos\"", 1);
    let error = bindings::read(Lang::Blood, &edited).unwrap_err();
    assert!(error.to_string().contains("was edited"), "{error}");
    assert!(bindings::read(Lang::Blood, "// something else\n").is_err());
}

/// The error of an app Blood can't bind.
fn blood_refusal(app: &App) -> String {
    let error = jazz_codegen::generate_app(Lang::Blood, app).unwrap_err();
    assert!(error.is_unsupported(), "{error}");
    error.to_string()
}

fn app_of(tables: &str) -> App {
    App::load(format!(r#"{{ "format": 1, "tables": {{ {tables} }} }}"#).as_bytes()).unwrap()
}

#[test]
fn blood_refuses_column_types_it_has_no_form_for() {
    use jazz::tools::public_schema::{ColumnType, RowDescriptor};
    // Column types no `jazz.app.json` spells, so the loaded app is changed.
    let nested = ColumnType::Row {
        columns: Box::new(RowDescriptor::new(Vec::new())),
    };
    for (ty, shown) in [
        (ColumnType::TransactionId, "a transaction id"),
        (
            ColumnType::ScalarEnum {
                name: "level".into(),
                variants: vec!["low".into()],
            },
            "a catalogue enum",
        ),
        (nested.clone(), "a nested row"),
        (
            ColumnType::Array {
                element: Box::new(nested),
            },
            "a nested row",
        ),
    ] {
        let mut app = app_of(r#""notes": { "columns": { "body": "string" } }"#);
        app.tables[0].columns[0].ty.ty = ty;
        assert_eq!(
            blood_refusal(&app),
            format!(
                "Reading column `notes.body`, which holds {shown}, is not supported in Blood bindings yet"
            )
        );
    }
}

#[test]
fn blood_refuses_encryption_computed_fields_and_transforms() {
    let app = |name: &str| {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/apps");
        App::load(&std::fs::read(dir.join(name).join("jazz.app.json")).unwrap()).unwrap()
    };
    assert_eq!(
        blood_refusal(&app("encrypted")),
        "Reading column `projects.name`, which is encrypted, is not supported in Blood bindings yet"
    );
    // An app that declares encryption is refused whatever its columns are.
    let mut declared = app("encrypted");
    for table in &mut declared.tables {
        table.columns.retain(|column| !column.encrypted);
    }
    assert_eq!(
        blood_refusal(&declared),
        "Opening an app that declares encryption is not supported in Blood bindings yet"
    );
    assert_eq!(
        blood_refusal(&app("computed")),
        "Reading column `people.email`, which has the transform `lowercase`, is not supported in Blood bindings yet"
    );
    let mut computed = app("computed");
    computed.tables.retain(|table| table.name == "tasks");
    computed.tables[0].columns.retain(|c| c.transform.is_none());
    assert_eq!(
        blood_refusal(&computed),
        "Reading computed field `tasks.priority` is not supported in Blood bindings yet"
    );
}

#[test]
fn blood_refuses_names_it_cannot_write_or_tell_apart() {
    for (tables, message) in [
        // Two authored names, one Blood name.
        (
            r#""notes": { "columns": { "dueAt": "int", "due_at": "int" } }"#,
            "column `notes.due_at` can't be bound in Blood: column `notes.dueAt` already has the name `due_at`; rename one of them",
        ),
        (
            r#""chatMembers": { "columns": { "a": "int" } }, "chat_members": { "columns": { "a": "int" } }"#,
            "table `chat_members` can't be bound in Blood: table `chatMembers` already has the namespace `jazzapp.chat_members`; rename one of them",
        ),
        (
            r#""note": { "columns": { "a": "int" } }, "notes": { "columns": { "a": "int" } }"#,
            "table `notes` can't be bound in Blood: table `note` already has the name `Note`; rename one of them",
        ),
        (
            r#""noteLevels": { "columns": { "a": "int" } }, "notes": { "columns": { "level": { "enum": ["a"] } } }"#,
            "column `notes.level` can't be bound in Blood: table `noteLevels` already has the name `NoteLevel`; rename one of them",
        ),
        (
            r#""notes": { "columns": { "level": { "enum": ["in-use", "inUse"] } } }"#,
            "value `inUse` of column `notes.level` can't be bound in Blood: value `in-use` already has the name `InUse`; rename one of them",
        ),
        // Names Blood has no form of.
        (
            r#""_1": { "columns": { "a": "int" } }"#,
            "table `_1` has no Blood name",
        ),
        (
            r#""notes": { "columns": { "_1": "int" } }"#,
            "column `notes._1` has no Blood name",
        ),
        (
            r#""notes": { "columns": { "level": { "enum": ["1"] } } }"#,
            "value `1` of column `notes.level` has no Blood name",
        ),
    ] {
        let error = blood_refusal(&app_of(tables));
        assert!(error.contains(message), "{error}");
    }
    // A column can't take the name of a function its table's namespace has.
    for (column, why) in [
        ("query", "every table already has a function `query`"),
        ("insert", "every table already has a function `insert`"),
        ("update", "every table already has a function `update`"),
        ("delete", "every table already has a function `delete`"),
        ("main", "Blood keeps `main` for programs"),
    ] {
        let app = app_of(&format!(
            r#""notes": {{ "columns": {{ "{column}": "int" }} }}"#
        ));
        assert_eq!(
            blood_refusal(&app),
            format!("column `notes.{column}` can't be bound in Blood: {why}; rename the column")
        );
    }
}

/// `self` names a field and a function as `r#self`, but no type, and only an
/// enum column names a type.
#[test]
fn blood_refuses_a_column_named_self_only_where_it_names_an_enum() {
    let app = |ty: &str| app_of(&format!(r#""notes": {{ "columns": {{ "self": {ty} }} }}"#));
    for ty in ["\"string\"", r#"{ "array": "int" }"#] {
        let generated = jazz_codegen::generate_app(Lang::Blood, &app(ty)).unwrap();
        for expected in ["pub r#self: ", "pub fn r#self() -> "] {
            assert!(generated.contains(expected), "{expected:?} in\n{generated}");
        }
    }
    for ty in [r#"{ "enum": ["a"] }"#, r#"{ "array": { "enum": ["a"] } }"#] {
        let error = blood_refusal(&app(ty));
        assert!(
            error.contains("column `notes.self` has no Blood name"),
            "{error}"
        );
    }
}

/// Blood has no enum without variants.
#[test]
fn blood_refuses_an_enum_without_values() {
    for ty in [r#"{ "enum": [] }"#, r#"{ "array": { "enum": [] } }"#] {
        assert_eq!(
            blood_refusal(&app_of(&format!(
                r#""notes": {{ "columns": {{ "level": {ty} }} }}"#
            ))),
            "Reading column `notes.level`, whose enum has no values, is not supported in Blood bindings yet"
        );
    }
}

/// Every float an insert or an update writes is checked first, and refused
/// by the column's authored name.
#[test]
fn blood_writes_check_floats() {
    let generated = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/blood-apps/types/jazz_app.blood"),
    )
    .unwrap();
    for expected in [
        "    jazzapp.finite(row.score, \"samples.score\")?\n",
        "    for item in row.scores { jazzapp.finite(item, \"samples.scores\")? }\n",
        "    if row.maybe_score is .Some(value) { jazzapp.finite(value, \"samples.maybeScore\")? }\n",
        "    if row.maybe_scores is .Some(value) { for item in value { jazzapp.finite(item, \"samples.maybeScores\")? } }\n",
        "    if patch.score is .Some(value) { jazzapp.finite(value, \"samples.score\")? }\n",
        "    if patch.scores is .Some(value) { for item in value { jazzapp.finite(item, \"samples.scores\")? } }\n",
        "    if patch.maybe_score is .Some(.Some(value)) { jazzapp.finite(value, \"samples.maybeScore\")? }\n",
        "    if patch.maybe_scores is .Some(.Some(value)) { for item in value { jazzapp.finite(item, \"samples.maybeScores\")? } }\n",
    ] {
        assert!(generated.contains(expected), "{expected:?} in\n{generated}");
    }
}

#[test]
fn blood_is_a_language_the_cli_selects() {
    assert_eq!(Lang::parse("blood").unwrap(), Lang::Blood);
    assert!(Lang::ALL.contains(&Lang::Blood));
    assert_eq!(Lang::Blood.marker(), "package.blood");
}

/// Each app's Swift bindings, committed beside it as `JazzApp.swift`; an
/// app the Swift back end refuses (computed fields, transforms) commits
/// none and is refused as unsupported.
#[test]
fn every_app_generates_its_committed_swift_byte_for_byte() {
    let mut generated_any = false;
    for dir in apps() {
        let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
        let path = dir.join(jazz_codegen::swift::FILE);
        let generated = match generate(Lang::Swift, &app_json) {
            Ok(generated) => generated,
            Err(error) => {
                assert!(error.is_unsupported(), "{}: {error}", dir.display());
                assert!(!path.exists(), "{} should not exist", path.display());
                continue;
            }
        };
        generated_any = true;
        assert_eq!(generated, generate(Lang::Swift, &app_json).unwrap());
        if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
            std::fs::write(&path, &generated).unwrap();
            continue;
        }
        let committed = std::fs::read_to_string(&path).unwrap_or_else(|_| {
            panic!(
                "{} is missing; run with JAZZ_UPDATE_FIXTURES=1",
                path.display()
            )
        });
        assert_eq!(
            generated,
            committed,
            "{} differs from what the generator writes",
            path.display()
        );
        let app = App::load(&app_json).unwrap();
        let recorded = bindings::read(Lang::Swift, &committed).unwrap();
        assert_eq!(recorded.source, app.source);
        assert_eq!(recorded.current, app.compiled.current);
        assert_eq!(recorded.format, Lang::Swift.format());
        assert_eq!(
            bindings::staleness(&app, Lang::Swift, Some(&committed)).unwrap(),
            None
        );
        // An edited embedded app is caught.
        let edited = committed.replacen(": \"string\"", ": \"boolean\"", 1);
        assert_ne!(edited, committed);
        assert!(bindings::read(Lang::Swift, &edited).is_err());
    }
    assert!(generated_any);
}

/// The StagePlan Swift example commits its bindings (`jazz-tools generate`
/// doesn't write Swift yet, so this test keeps them current).
/// `JAZZ_UPDATE_FIXTURES=1` rewrites them.
#[test]
fn the_stage_plan_swift_example_commits_its_bindings() {
    let dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/stage-plan/apps/swift-cli");
    let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
    let generated = generate(Lang::Swift, &app_json).unwrap();
    let path = dir.join(jazz_codegen::swift::FILE);
    if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
        std::fs::write(&path, &generated).unwrap();
        return;
    }
    let committed = std::fs::read_to_string(&path).unwrap();
    assert_eq!(
        generated,
        committed,
        "{} is stale: run with JAZZ_UPDATE_FIXTURES=1",
        path.display()
    );
}

/// StagePlan's Go example commits what the Go back end writes, byte for
/// byte (checked here rather than with `jazz-tools generate --check`, so
/// it holds while Go is switched off in the CLI).
#[test]
fn the_stage_plan_go_example_commits_current_bindings() {
    let dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/stage-plan/apps/go-cli");
    let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
    let generated = generate(Lang::Go, &app_json).unwrap();
    let path = dir.join(jazz_codegen::go::FILE);
    if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
        std::fs::write(&path, &generated).unwrap();
        return;
    }
    assert_eq!(
        generated,
        std::fs::read_to_string(&path).unwrap(),
        "{} is stale; run with JAZZ_UPDATE_FIXTURES=1",
        path.display()
    );
}

/// Computed fields and transforms run in Go: a generated `Computed`
/// interface the app implements, which `Open` takes.
#[test]
fn go_computed_fields_and_transforms_are_an_interface() {
    let generated = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/go-apps/computed/jazzapp/jazz_app.go"),
    )
    .unwrap();
    for expected in [
        "func Open(ctx context.Context, cfg jazz.Config, computed Computed) (*jazz.DB, error) {",
        "\tTaskPriority(score int32, status TaskStatus) TaskPriority",
        "\tTaskLabel(title string, dueAt *string) *string",
        "\tIsoDateView(stored jazz.Timestamp) (string, error)",
        "\tIsoDateStored(view string) (jazz.Timestamp, error)",
        "\tLowercaseView(stored string) (string, error)",
        "func (r *Task) JazzDecode(app any, fields map[string]json.RawMessage) error {",
        "func (r NewTask) JazzEncode(app any) (any, error) {",
        "func (p TaskPatch) JazzEncode(app any) (any, error) {",
    ] {
        assert!(generated.contains(expected), "{expected:?} in\n{generated}");
    }
}

/// The Jazz Swift package's tests compile and run the bindings of
/// `tests/apps/computed` (computed fields and transforms) from a copy.
/// `JAZZ_UPDATE_FIXTURES=1` rewrites it.
#[test]
fn the_swift_package_tests_the_computed_bindings() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let app_json = std::fs::read(root.join("tests/apps/computed/jazz.app.json")).unwrap();
    let generated = generate(Lang::Swift, &app_json).unwrap();
    let path = root.join("../../packages/jazz-swift/Tests/JazzTests/ComputedApp.swift");
    if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
        if path.parent().unwrap().exists() {
            std::fs::write(&path, &generated).unwrap();
        }
        return;
    }
    // Absent where the package isn't in the checkout.
    if let Ok(committed) = std::fs::read_to_string(&path) {
        assert_eq!(
            generated,
            committed,
            "{} is stale: run with JAZZ_UPDATE_FIXTURES=1",
            path.display()
        );
    }
}

#[test]
fn every_app_generates_its_committed_kotlin_byte_for_byte() {
    for dir in apps() {
        let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
        let app = App::load(&app_json).unwrap();
        let path = dir.join("JazzApp.kt");
        let generated = match generate(Lang::Kotlin, &app_json) {
            Ok(generated) => generated,
            Err(error) => {
                // Computed fields and transforms aren't supported in Kotlin yet.
                assert!(error.is_unsupported(), "{}: {error}", dir.display());
                assert!(!path.exists(), "{} should not exist", path.display());
                continue;
            }
        };
        assert_eq!(generated, generate(Lang::Kotlin, &app_json).unwrap());
        let recorded = bindings::read(Lang::Kotlin, &generated).unwrap();
        assert_eq!(recorded.source, app.source);
        assert_eq!(recorded.format, Lang::Kotlin.format());
        assert_eq!(
            bindings::staleness(&app, Lang::Kotlin, Some(&generated)).unwrap(),
            None
        );
        if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
            std::fs::write(&path, &generated).unwrap();
            continue;
        }
        let committed = std::fs::read_to_string(&path).unwrap_or_else(|_| {
            panic!(
                "{} is missing; run with JAZZ_UPDATE_FIXTURES=1",
                path.display()
            )
        });
        assert_eq!(generated, committed, "{} differs", path.display());
    }
}

#[test]
fn kotlin_refuses_edited_bindings() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/apps/notes");
    let generated = generate(
        Lang::Kotlin,
        &std::fs::read(dir.join("jazz.app.json")).unwrap(),
    )
    .unwrap();
    // CRLF, as an editor on Windows leaves it, still reads.
    assert!(bindings::read(Lang::Kotlin, &generated.replace('\n', "\r\n")).is_ok());
    let edited = generated.replacen("\\\"notes\\\"", "\\\"memos\\\"", 1);
    let error = bindings::read(Lang::Kotlin, &edited).unwrap_err();
    assert!(error.to_string().contains("was edited"), "{error}");
    assert!(bindings::read(Lang::Kotlin, "// something else\n").is_err());
}

#[test]
fn kotlin_bindings_read_back_with_columns_named_as_their_constants() {
    let app = br#"{ "format": 1, "tables": { "items": { "columns": { "source": "string", "app": "string?", "APP": "int" } } } }"#;
    let loaded = App::load(app).unwrap();
    let generated = generate(Lang::Kotlin, app).unwrap();
    let recorded = bindings::read(Lang::Kotlin, &generated).unwrap();
    assert_eq!(recorded.source, loaded.source);
    assert_eq!(
        bindings::staleness(&loaded, Lang::Kotlin, Some(&generated)).unwrap(),
        None
    );
}

#[test]
fn kotlin_tables_may_be_named_as_stdlib_and_runtime_types() {
    // The file names everything outside `jazzapp` fully qualified.
    for (table, ty) in [
        ("results", "Result"),
        ("lists", "List"),
        ("units", "Unit"),
        ("columns", "Column"),
        ("strings", "String"),
    ] {
        let app = format!(
            r#"{{ "format": 1, "tables": {{ "{table}": {{ "columns": {{ "a": "string" }} }} }} }}"#
        );
        let generated = generate(Lang::Kotlin, app.as_bytes()).unwrap();
        assert!(
            generated.contains(&format!("public data class {ty}(")),
            "{generated}"
        );
        assert!(!generated.contains("\nimport "), "the file imports nothing");
    }
    // Names that clash inside the package are still refused.
    let app = br#"{ "format": 1, "tables": { "tasks": { "columns": { "a": "string" } }, "newTasks": { "columns": { "a": "string" } } } }"#;
    let error = generate(Lang::Kotlin, app).unwrap_err();
    assert!(
        error.to_string().contains("Kotlin type `NewTask`"),
        "{error}"
    );
}

#[test]
fn kotlin_is_a_cli_language() {
    assert_eq!(Lang::parse("kotlin").unwrap(), Lang::Kotlin);
    assert!(Lang::ALL.contains(&Lang::Kotlin));
}

#[test]
fn the_stage_plan_kotlin_cli_commits_its_bindings_byte_for_byte() {
    kotlin_example_commits_its_bindings_byte_for_byte("examples/stage-plan/apps/kotlin-cli");
}

#[test]
fn the_docs_todo_kotlin_client_commits_its_bindings_byte_for_byte() {
    kotlin_example_commits_its_bindings_byte_for_byte("examples/docs/todo-client-kotlin");
}

/// A Kotlin example's committed `src/main/kotlin/JazzApp.kt` is what the generator writes.
fn kotlin_example_commits_its_bindings_byte_for_byte(example: &str) {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(example);
    let app_json = std::fs::read(dir.join("jazz.app.json")).unwrap();
    let generated = generate(Lang::Kotlin, &app_json).unwrap();
    let path = dir.join(jazz_codegen::kotlin::FILE);
    if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
        std::fs::write(&path, &generated).unwrap();
        return;
    }
    assert_eq!(
        generated,
        std::fs::read_to_string(&path).unwrap(),
        "{} differs from what the generator writes; run with JAZZ_UPDATE_FIXTURES=1",
        path.display()
    );
}
