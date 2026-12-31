//! `jazz-tools generate [--check]` and `jazz-tools migrations create` on an
//! app's directory: its two files, the languages it's written in and their
//! committed bindings. The one implementation: the `jazz-tools` binary runs
//! it directly and the npm CLI through jazz-napi, so both pick the same
//! languages and write the same bytes.

use std::path::{Path, PathBuf};

use crate::bindings::{self, Staleness};
use crate::{App, Lang, effect};
use jazz::tools::deployment::artifact::{self, APP_FILE, PERMISSIONS_FILE};

/// Why a command refused: its message, and for a refusal callers must tell
/// apart without reading it, a JavaScript `error.code` for the bindings.
/// Reads as the message (`&str`), so callers that only print it don't
/// change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectError {
    message: String,
    code: Option<&'static str>,
}

impl ProjectError {
    /// The bindings' `error.code`, when the refusal has one: system
    /// policies newer than this Jazz derives.
    pub fn code(&self) -> Option<&'static str> {
        self.code
    }

    fn from_artifact(error: artifact::ArtifactError) -> Self {
        Self {
            code: (error.kind() == artifact::ArtifactErrorKind::UnsupportedSystemPolicies)
                .then_some(artifact::system_tables::UNSUPPORTED_SYSTEM_POLICIES_JS_CODE),
            message: error.to_string(),
        }
    }

    fn from_codegen(error: crate::CodegenError) -> Self {
        Self {
            code: error
                .is_unsupported_system_policies()
                .then_some(artifact::system_tables::UNSUPPORTED_SYSTEM_POLICIES_JS_CODE),
            message: error.to_string(),
        }
    }
}

impl From<String> for ProjectError {
    fn from(message: String) -> Self {
        Self {
            message,
            code: None,
        }
    }
}

impl std::ops::Deref for ProjectError {
    type Target = str;
    fn deref(&self) -> &str {
        &self.message
    }
}

impl std::fmt::Display for ProjectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ProjectError {}

impl From<ProjectError> for String {
    fn from(error: ProjectError) -> Self {
        error.message
    }
}

impl PartialEq<String> for ProjectError {
    fn eq(&self, other: &String) -> bool {
        self.message == *other
    }
}

/// What a command did, for the caller to print.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    /// Lines for stdout.
    pub notes: Vec<String>,
    /// Lines for stderr (warnings).
    pub warnings: Vec<String>,
    /// Bindings files written, relative to the directory.
    pub written: Vec<String>,
    /// Bindings files that were already up to date, relative to the directory.
    pub current: Vec<String>,
    /// `migrations create`: whether `jazz.app.json` changed.
    pub changed: bool,
    /// `migrations create`: JSON paths of the TODOs left to resolve.
    pub todos: Vec<String>,
}

fn read(path: &Path) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|error| format!("{}: {error}", shown(&path)))
}

fn read_optional(path: &Path) -> Result<Option<String>, String> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(Some(text)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("{}: {error}", shown(&path))),
    }
}

/// `path` as a message shows it: relative to the current directory when
/// it's below it, as both CLIs print paths.
fn shown<P: AsRef<Path> + ?Sized>(path: &P) -> String {
    let path = path.as_ref();
    let relative = std::env::current_dir()
        .ok()
        .and_then(|cwd| path.strip_prefix(cwd).ok().map(Path::to_path_buf));
    match relative {
        Some(relative) if relative.as_os_str().is_empty() => ".".into(),
        Some(relative) => relative.display().to_string(),
        None => path.display().to_string(),
    }
}

fn bindings_path(dir: &Path, lang: Lang) -> PathBuf {
    dir.join(lang.file())
}

/// A language bindings are generated in, and whether `jazz-tools` found it
/// by itself rather than being told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Selected {
    pub lang: Lang,
    /// Found by its marker alone (no `--lang`, no committed bindings):
    /// a language its back end can't handle the app in yet is skipped
    /// with a warning rather than refused.
    pub detected: bool,
}

impl From<Lang> for Selected {
    fn from(lang: Lang) -> Self {
        Self {
            lang,
            detected: false,
        }
    }
}

/// The languages `dir`'s app is written in: those given, or else each that
/// [`Lang::detected_in`] finds there (a `package.json`; a `Cargo.toml` of
/// a crate depending on `jazz-app-support`; a `Package.swift` depending on Jazz;
/// a `go.mod` requiring `jazz-go`; a `package.blood` depending on `jazz`) or
/// whose bindings are committed there.
pub fn languages(dir: &Path, given: &[Lang]) -> Result<Vec<Selected>, String> {
    languages_or(dir, given, None)
}

/// Manifests of the ecosystems Jazz generates bindings for. A directory
/// with one of these belongs to that language even while its bindings are
/// switched off, so no fallback language is assumed there.
pub const LANGUAGE_MANIFESTS: &[&str] = &[
    "package.json",
    "Cargo.toml",
    "Package.swift",
    "build.gradle",
    "build.gradle.kts",
    "settings.gradle",
    "settings.gradle.kts",
    "go.mod",
    "package.blood",
];

/// [`languages`], and `fallback` when nothing is detected and no
/// [`LANGUAGE_MANIFESTS`] sits beside `jazz.app.json`: the npm CLI passes
/// TypeScript, as running it says the app is a Node one, but never where
/// another language's manifest says otherwise.
pub fn languages_or(
    dir: &Path,
    given: &[Lang],
    fallback: Option<Lang>,
) -> Result<Vec<Selected>, String> {
    if let Some(lang) = fallback
        && given.is_empty()
        && !Lang::ALL
            .iter()
            .any(|l| l.detected_in(dir) || bindings_path(dir, *l).exists())
        && !LANGUAGE_MANIFESTS.iter().any(|m| dir.join(m).exists())
    {
        return Ok(vec![Selected::from(lang)]);
    }
    if !given.is_empty() {
        return Ok(given.iter().copied().map(Selected::from).collect());
    }
    let found: Vec<Selected> = Lang::ALL
        .iter()
        .copied()
        .filter_map(|lang| {
            if bindings_path(dir, lang).exists() {
                Some(Selected::from(lang))
            } else {
                lang.detected_in(dir).then_some(Selected {
                    lang,
                    detected: true,
                })
            }
        })
        .collect();
    if found.is_empty() {
        return Err(format!(
            "{}: nothing beside {APP_FILE} says which language to generate bindings in \
             (a package.json, the Cargo.toml of a crate depending on jazz-app-support, a Package.swift depending on Jazz (jazz-swift), a build.gradle.kts or build.gradle depending on jazz-kotlin, a go.mod requiring jazz-go, or a package.blood depending on jazz); pass --lang",
            shown(&dir),
        ));
    }
    Ok(found)
}

/// Check `dir`'s `jazz.app.json` (and `jazz.permissions.json`, when there
/// is one) and its bindings in each of `langs`. With `check`, refuse stale
/// bindings; otherwise regenerate them, unless `tables` changed without a
/// migration (the bindings hold the only copy of the version to migrate
/// from), which is refused before any file is written. A committed
/// `jazz.effect.generated.ts` is kept current (and checked) beside the TS
/// bindings; [`generate_with`] creates it.
pub fn generate(dir: &Path, langs: &[Selected], check: bool) -> Result<Outcome, ProjectError> {
    generate_with(dir, langs, check, false)
}

/// [`generate`], with `effect_schema` (`--effect-schema`) asking for the
/// Effect Schemas beside the TS bindings ([`crate::effect`]) whether or not
/// they are there yet: plain `generate` writes them the first time, and
/// `--check` refuses their absence.
pub fn generate_with(
    dir: &Path,
    langs: &[Selected],
    check: bool,
    effect_schema: bool,
) -> Result<Outcome, ProjectError> {
    let mut outcome = Outcome::default();
    let app_json = read(&dir.join(APP_FILE))?;
    let app = App::load(&app_json).map_err(ProjectError::from_artifact)?;
    outcome.warnings.extend(app.warnings.iter().cloned());
    if let Some(permissions) = read_optional(&dir.join(PERMISSIONS_FILE))? {
        artifact::load(&app_json, permissions.as_bytes()).map_err(ProjectError::from_artifact)?;
    }
    let mut stale = Vec::new();
    // Current by their source and format; plain `generate` still rewrites
    // those whose generated output changed (a generator fix).
    let mut refresh = Vec::new();
    let mut skipped = Vec::new();
    let mut current = 0;
    for &selected in langs {
        let lang = selected.lang;
        let path = bindings_path(dir, lang);
        let committed = read_optional(&path)?;
        match bindings::staleness(&app, lang, committed.as_deref()).map_err(|e| e.to_string())? {
            None if !check => {
                current += 1;
                refresh.push((selected, path, committed.unwrap_or_default()));
            }
            None => {
                current += 1;
                outcome.current.push(lang.file().to_string());
                outcome
                    .notes
                    .push(format!("{} is up to date", shown(&path)));
            }
            Some(Staleness::SchemaChanged) => {
                return Err(format!(
                    "{}: {}",
                    shown(&path),
                    Staleness::SchemaChanged.message(lang)
                )
                .into());
            }
            Some(Staleness::Unreadable(why)) if !check => {
                outcome.warnings.push(format!(
                    "{why}; regenerating it, so a change of `tables` since can't be caught this time"
                ));
                stale.push((selected, path, Staleness::Unreadable(why)));
            }
            Some(staleness) => stale.push((selected, path, staleness)),
        }
    }
    // Generate every language before writing any, so a refusal in one
    // leaves no file half-updated.
    let mut generated = Vec::new();
    for (selected, path, staleness) in stale {
        let text = match crate::generate_app(selected.lang, &app) {
            Ok(text) => text,
            // Found only by its marker: not this app's language yet.
            Err(error) if selected.detected && error.is_unsupported() => {
                skipped.push(format!("{}: {error}", shown(&path)));
                continue;
            }
            Err(error) => return Err(format!("{}: {error}", shown(&path)).into()),
        };
        if check {
            return Err(match staleness {
                // "no <file>: …" names the file already.
                Staleness::Missing => Staleness::Missing.message(selected.lang),
                other => format!("{}: {}", shown(&path), other.message(selected.lang)),
            }
            .into());
        }
        generated.push((selected.lang.file(), path, text));
    }
    for (selected, path, committed) in refresh {
        let text = crate::generate_app(selected.lang, &app)
            .map_err(|error| format!("{}: {error}", shown(&path)))?;
        if bindings::output_changed(selected.lang, &committed, &text) {
            outcome.notes.push(format!(
                "{}: this jazz-tools generates it differently; rewriting it",
                shown(&path)
            ));
            generated.push((selected.lang.file(), path, text));
        } else {
            outcome.current.push(selected.lang.file().to_string());
            outcome
                .notes
                .push(format!("{} is up to date", shown(&path)));
        }
    }
    if !skipped.is_empty() {
        // Some other language must be the app's.
        if current == 0 && generated.is_empty() {
            return Err(skipped.join("\n").into());
        }
        outcome.warnings.extend(
            skipped
                .into_iter()
                .map(|why| format!("skipped {why} (pass --lang to make this an error)")),
        );
    }
    let ts = langs.iter().any(|s| s.lang == Lang::TypeScript);
    if let Some(text) = effect_schemas(dir, &app, ts, check, effect_schema, &mut outcome)? {
        generated.push((effect::FILE, dir.join(effect::FILE), text));
    }
    for (file, path, text) in generated {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| format!("{}: {error}", shown(&parent)))?;
        }
        std::fs::write(&path, text).map_err(|error| format!("{}: {error}", shown(&path)))?;
        outcome.written.push(file.to_string());
        outcome.notes.push(format!("wrote {}", shown(&path)));
    }
    Ok(outcome)
}

/// The Effect Schemas `generate` writes, if any: when asked for
/// (`requested`) or committed, beside TS bindings (`ts`). With `check`, a
/// stale or missing file is refused instead; a current one is noted in
/// `outcome`.
fn effect_schemas(
    dir: &Path,
    app: &App,
    ts: bool,
    check: bool,
    requested: bool,
    outcome: &mut Outcome,
) -> Result<Option<String>, String> {
    let path = dir.join(effect::FILE);
    if !ts {
        if requested {
            return Err(format!(
                "{}: --effect-schema writes Effect Schemas beside the TypeScript bindings, \
                 and this app's aren't being generated; pass --lang ts",
                shown(&path)
            ));
        }
        // Another language's run (`--lang rust`) leaves them alone.
        return Ok(None);
    }
    let committed = read_optional(&path)?;
    if committed.is_none() && !requested {
        return Ok(None);
    }
    let up_to_date = |outcome: &mut Outcome| {
        outcome.current.push(effect::FILE.to_string());
        outcome
            .notes
            .push(format!("{} is up to date", shown(&path)));
    };
    let staleness = effect::staleness(app, committed.as_deref());
    if check {
        return match staleness {
            None => {
                up_to_date(outcome);
                Ok(None)
            }
            Some(Staleness::Missing) => Err(format!(
                "no {}: run `npx jazz-tools generate --effect-schema`",
                effect::FILE
            )),
            Some(Staleness::Unreadable(why)) => Err(format!("{}: {why}", shown(&path))),
            Some(_) => Err(format!(
                "{}: Effect Schemas out of date: run `npx jazz-tools generate`",
                shown(&path)
            )),
        };
    }
    let text = effect::generate(app).map_err(|error| format!("{}: {error}", shown(&path)))?;
    match (staleness, committed) {
        (None, Some(committed)) if !effect::output_changed(&committed, &text) => {
            up_to_date(outcome);
            return Ok(None);
        }
        (None, _) => outcome.notes.push(format!(
            "{}: this jazz-tools generates it differently; rewriting it",
            shown(&path)
        )),
        (Some(Staleness::Unreadable(why)), _) => {
            outcome.warnings.push(format!("{why}; regenerating it"));
        }
        _ => {}
    }
    Ok(Some(text))
}

/// Write the migration from the version `dir`'s committed bindings were
/// generated from to its edited `tables`, named `name`, and regenerate the
/// bindings in each of `langs` once the migration has no TODOs left.
pub fn migrations_create(
    dir: &Path,
    langs: &[Selected],
    name: &str,
) -> Result<Outcome, ProjectError> {
    let mut outcome = Outcome::default();
    let app_path = dir.join(APP_FILE);
    let app_json = read(&app_path)?;
    // Every language's bindings record the same version; the first there is
    // tells it.
    let mut committed = None;
    for &Selected { lang, .. } in langs {
        if let Some(text) = read_optional(&bindings_path(dir, lang))? {
            committed = Some((lang, text));
            break;
        }
    }
    let Some((lang, text)) = committed else {
        // No version to migrate from, but the app still moves to the newest
        // system policies, as every `migrations create` moves it.
        if let Some(&Selected { lang, .. }) = langs.first() {
            let created = crate::migrations::create(lang, &app_json, None, name)
                .map_err(ProjectError::from_codegen)?;
            if created.app.as_bytes() != app_json.as_slice() {
                std::fs::write(&app_path, &created.app)
                    .map_err(|error| format!("{}: {error}", shown(&app_path)))?;
                outcome.changed = true;
            }
            outcome.notes.extend(created.note);
        }
        outcome.notes.push(
            "no committed bindings, so no earlier version to migrate from: run `npx jazz-tools generate`"
                .into(),
        );
        return Ok(outcome);
    };
    let created = crate::migrations::create(lang, &app_json, Some(&text), name)
        .map_err(ProjectError::from_codegen)?;
    // Unchanged `tables` may still move an encrypted app to the newest
    // system policies, which changes the file but adds no version.
    if !created.changed && created.app.as_bytes() == app_json.as_slice() {
        outcome.notes.push(
            created
                .note
                .unwrap_or_else(|| "no schema change to migrate".into()),
        );
        return Ok(outcome);
    }
    std::fs::write(&app_path, &created.app)
        .map_err(|error| format!("{}: {error}", shown(&app_path)))?;
    outcome.changed = true;
    outcome.todos = created.todos.clone();
    if created.changed {
        outcome
            .notes
            .push(format!("wrote migration `{name}` in {}", shown(&app_path)));
    } else {
        outcome.notes.push(format!(
            "no schema change to migrate; updated {}",
            shown(&app_path)
        ));
    }
    outcome.notes.extend(created.note.clone());
    if created.todos.is_empty() {
        let generated = generate(dir, langs, false)?;
        outcome.notes.extend(generated.notes);
        outcome.warnings.extend(generated.warnings);
        outcome.written = generated.written;
        outcome.current = generated.current;
    } else {
        outcome.notes.push(format!(
            "resolve {} TODO{} in {}, then run `npx jazz-tools generate`:",
            created.todos.len(),
            if created.todos.len() == 1 { "" } else { "s" },
            APP_FILE
        ));
        outcome
            .notes
            .extend(created.todos.iter().map(|path| format!("  {path}")));
    }
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;

    const V1: &str =
        r#"{ "format": 1, "tables": { "todos": { "columns": { "title": "string" } } } }"#;
    const V2: &str = r#"{ "format": 1, "tables": { "todos": { "columns": { "title": "string", "done": { "type": "boolean", "default": false } } } } }"#;

    fn dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "jazz-cli-app-files-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Alice ships bindings after dropping notes.detail. Its old type is still
    /// part of what shipped, even though no current column uses it.
    #[test]
    fn staleness_protects_recorded_history() {
        let shipped = r#"{
            "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
            "tables": { "notes": {
                "columns": { "summary": "bytes" },
                "encryption": { "space": "id", "scope": "notes", "columns": { "summary": "string?" } }
            } },
            "history": { "v1": { "tables": { "notes": {
                "columns": { "summary": "bytes", "detail": "bytes" },
                "encryption": { "space": "id", "scope": "notes", "columns": { "summary": "string?", "detail": "string" } }
            } } } },
            "migrations": [{ "from": "v1", "migrate": { "notes": {
                "detail": { "drop": "bytes", "backwardsDefault": "" }
            } } }]
        }"#;
        let edited = shipped.replace(r#""detail": "string""#, r#""detail": "int""#);
        let app = App::load(edited.as_bytes()).unwrap();

        for lang in [Lang::TypeScript, Lang::Rust] {
            let committed = crate::generate(lang, shipped.as_bytes()).unwrap();
            let error = bindings::staleness(&app, lang, Some(&committed))
                .expect_err("the declarations of the retired column must stay the same");
            assert!(
                error.message().contains("notes.detail"),
                "{lang:?}: {error}"
            );
        }
    }

    /// Alice regenerates her bindings after editing the type notes.detail
    /// shipped with in history: generate, `--check` and `migrations create`
    /// all refuse, naming the version and the column, and leave both files
    /// as they were.
    fn check_recorded_history(lang: Lang) {
        let shipped = r#"{
            "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
            "tables": { "notes": {
                "columns": { "summary": "bytes" },
                "encryption": { "space": "id", "scope": "notes", "columns": { "summary": "string?" } }
            } },
            "history": { "v1": { "tables": { "notes": {
                "columns": { "summary": "bytes", "detail": "bytes" },
                "encryption": { "space": "id", "scope": "notes", "columns": { "summary": "string?", "detail": "string" } }
            } } } },
            "migrations": [{ "from": "v1", "migrate": { "notes": {
                "detail": { "drop": "bytes", "backwardsDefault": "" }
            } } }]
        }"#;
        let dir = dir();
        let langs = [lang.into()];
        let app_path = dir.join(APP_FILE);
        std::fs::write(&app_path, shipped).unwrap();
        assert_eq!(
            generate(&dir, &langs, false).unwrap().written,
            [lang.file()]
        );
        assert_eq!(
            generate(&dir, &langs, false).unwrap().current,
            [lang.file()]
        );
        let bindings = dir.join(lang.file());
        let original = std::fs::read(&bindings).unwrap();
        let app = App::load(shipped.as_bytes()).unwrap();
        let (history, _) = app
            .compiled
            .schemas
            .iter()
            .find(|(hash, _)| *hash != app.compiled.current)
            .unwrap();

        let edited = shipped.replace(r#""detail": "string""#, r#""detail": "int""#);
        std::fs::write(&app_path, &edited).unwrap();
        for error in [
            generate(&dir, &langs, false)
                .expect_err("generate must preserve the committed history"),
            generate(&dir, &langs, true).expect_err("validation must refuse the edit"),
            migrations_create(&dir, &langs, "edit-history")
                .expect_err("migration creation must refuse the edit"),
        ] {
            assert!(
                error.contains(&history.to_string()[..12])
                    && error.contains("notes.detail")
                    && error.contains("can't change"),
                "{error}"
            );
        }
        assert_eq!(std::fs::read(&bindings).unwrap(), original);
        assert_eq!(std::fs::read_to_string(app_path).unwrap(), edited);
        std::fs::remove_dir_all(dir).unwrap();
    }

    const ENCRYPTED: &str = r#"{
  "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
  "tables": {
    "notes": {
      "columns": { "detail": "bytes" },
      "encryption": { "space": "id", "scope": "notes", "columns": { "detail": "string" } }
    }
  }
}
"#;

    /// Alice's encrypted app is on the first system tables and system
    /// policies, and her schema hasn't changed. `migrations create` moves it
    /// to the newest of both, saying so in one line: the newer tables are a
    /// new version, reached by a migration with no steps of her own. Run
    /// again, it has nothing to do.
    #[test]
    fn migrations_create_moves_an_unchanged_app_to_newer_system_tables() {
        let fixture =
            jazz::tools::deployment::artifact::system_tables::test_fixture_system_tables_version();
        let policies = jazz::tools::deployment::artifact::system_tables::latest_system_policies();
        let dir = dir();
        let langs = [Lang::TypeScript.into()];
        let app_path = dir.join(APP_FILE);
        std::fs::write(&app_path, ENCRYPTED).unwrap();
        generate(&dir, &langs, false).unwrap();

        let outcome = migrations_create(&dir, &langs, "move").unwrap();
        assert!(outcome.changed && outcome.todos.is_empty(), "{outcome:?}");
        let moved = format!(
            "moved the app to Jazz's system tables version {fixture} and system policies version {policies}"
        );
        assert!(outcome.notes.contains(&moved), "{:?}", outcome.notes);
        let text = std::fs::read_to_string(&app_path).unwrap();
        let file: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(file["systemTablesVersion"], fixture);
        assert_eq!(file["encryption"]["systemPolicies"], policies);
        assert_eq!(file["migrations"].as_array().unwrap().len(), 1);
        let app = App::load(text.as_bytes()).unwrap();
        assert_eq!(app.compiled.schemas.len(), 2);

        let again = migrations_create(&dir, &langs, "again").unwrap();
        assert!(!again.changed, "{again:?}");
        assert_eq!(again.notes, ["no schema change to migrate"]);
        assert_eq!(std::fs::read_to_string(&app_path).unwrap(), text);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Alice's encrypted app is on the newest system tables but the first
    /// system policies, and her schema hasn't changed. `migrations create`
    /// moves it to the newest policies, saying so, without a new version:
    /// only `encryption.systemPolicies` changes, and the bindings are
    /// regenerated. Run again, it has nothing to do.
    #[test]
    fn migrations_create_moves_an_unchanged_app_to_newer_system_policies() {
        let fixture =
            jazz::tools::deployment::artifact::system_tables::test_fixture_system_tables_version();
        let policies = jazz::tools::deployment::artifact::system_tables::latest_system_policies();
        assert!(policies > 1);
        let dir = dir();
        let langs = [Lang::TypeScript.into()];
        let app_path = dir.join(APP_FILE);
        let first = ENCRYPTED.replacen(
            r#""tables""#,
            &format!(r#""systemTablesVersion": {fixture}, "tables""#),
            1,
        );
        std::fs::write(&app_path, &first).unwrap();
        generate(&dir, &langs, false).unwrap();
        let before = App::load(first.as_bytes()).unwrap();

        let outcome = migrations_create(&dir, &langs, "move").unwrap();
        assert!(outcome.changed && outcome.todos.is_empty(), "{outcome:?}");
        let moved = format!(
            "moved the app to Jazz's system tables version {fixture} and system policies version {policies}"
        );
        assert!(outcome.notes.contains(&moved), "{:?}", outcome.notes);
        assert_eq!(outcome.written, [Lang::TypeScript.file()]);
        let text = std::fs::read_to_string(&app_path).unwrap();
        let file: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(file["encryption"]["systemPolicies"], policies);
        assert!(file.get("migrations").is_none() && file.get("history").is_none());
        let app = App::load(text.as_bytes()).unwrap();
        assert_eq!(app.compiled.current, before.compiled.current);
        let settings = |app: &App| app.compiled.encryption.as_ref().unwrap().settings.clone();
        assert_eq!(settings(&before).system_policies, 1);
        assert_eq!(settings(&app).system_policies, policies);

        let again = migrations_create(&dir, &langs, "again").unwrap();
        assert!(!again.changed, "{again:?}");
        assert_eq!(again.notes, ["no schema change to migrate"]);
        assert_eq!(std::fs::read_to_string(&app_path).unwrap(), text);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Alice's encrypted JSON app has no bindings yet, so `migrations create`
    /// has no version to migrate from. It still moves the app to the newest
    /// system policies, saying so, and points her at `generate`, which
    /// never moves it.
    #[test]
    fn migrations_create_moves_an_app_without_bindings_to_newer_system_policies() {
        let fixture =
            jazz::tools::deployment::artifact::system_tables::test_fixture_system_tables_version();
        let policies = jazz::tools::deployment::artifact::system_tables::latest_system_policies();
        let dir = dir();
        let langs = [Lang::TypeScript.into()];
        let app_path = dir.join(APP_FILE);
        let first = ENCRYPTED.replacen(
            r#""tables""#,
            &format!(r#""systemTablesVersion": {fixture}, "tables""#),
            1,
        );
        std::fs::write(&app_path, &first).unwrap();

        let outcome = migrations_create(&dir, &langs, "move").unwrap();
        assert!(outcome.changed, "{outcome:?}");
        let moved = format!(
            "moved the app to Jazz's system tables version {fixture} and system policies version {policies}"
        );
        assert_eq!(outcome.notes[0], moved, "{:?}", outcome.notes);
        assert!(outcome.notes[1].contains("run `npx jazz-tools generate`"));
        let text = std::fs::read_to_string(&app_path).unwrap();
        let file: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(file["encryption"]["systemPolicies"], policies);
        assert!(file.get("migrations").is_none() && file.get("history").is_none());

        let again = migrations_create(&dir, &langs, "again").unwrap();
        assert!(!again.changed && again.notes.len() == 1, "{again:?}");
        assert_eq!(std::fs::read_to_string(&app_path).unwrap(), text);

        // An app without encrypted tables has no system policies to move.
        let plain = r#"{
  "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
  "tables": { "notes": { "columns": { "title": "string" } } }
}
"#;
        std::fs::write(&app_path, plain).unwrap();
        let untouched = migrations_create(&dir, &langs, "plain").unwrap();
        assert!(!untouched.changed, "{untouched:?}");
        assert_eq!(std::fs::read_to_string(&app_path).unwrap(), plain);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Alice's encrypted app on the first system policies only gains a
    /// single-column index: no migration is needed, and `migrations create`
    /// still moves the app to the newest system policies, saying so.
    #[test]
    fn migrations_create_moves_an_index_only_change_to_newer_system_policies() {
        let fixture =
            jazz::tools::deployment::artifact::system_tables::test_fixture_system_tables_version();
        let policies = jazz::tools::deployment::artifact::system_tables::latest_system_policies();
        let dir = dir();
        let langs = [Lang::TypeScript.into()];
        let app_path = dir.join(APP_FILE);
        let first = ENCRYPTED
            .replacen(
                r#""tables""#,
                &format!(r#""systemTablesVersion": {fixture}, "tables""#),
                1,
            )
            .replacen(
                r#""columns": { "detail": "bytes" },"#,
                r#""columns": { "detail": "bytes", "rank": "int?" },"#,
                1,
            );
        std::fs::write(&app_path, &first).unwrap();
        generate(&dir, &langs, false).unwrap();
        let index_only = first.replacen(
            r#""columns": { "detail": "bytes", "rank": "int?" },"#,
            r#""columns": { "detail": "bytes", "rank": "int?" }, "indexes": ["rank"],"#,
            1,
        );
        assert_ne!(index_only, first);
        std::fs::write(&app_path, &index_only).unwrap();

        let outcome = migrations_create(&dir, &langs, "index").unwrap();
        let moved = format!(
            "moved the app to Jazz's system tables version {fixture} and system policies version {policies}"
        );
        assert!(
            outcome.notes.iter().any(|note| note.contains(&moved)),
            "{:?}",
            outcome.notes
        );
        let text = std::fs::read_to_string(&app_path).unwrap();
        let file: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(file["encryption"]["systemPolicies"], policies);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Alice regenerates TypeScript bindings with a dropped column in their history.
    #[test]
    fn typescript_bindings_protect_recorded_history() {
        check_recorded_history(Lang::TypeScript);
    }

    /// Alice regenerates Rust bindings with a dropped column in their history.
    #[test]
    fn rust_bindings_protect_recorded_history() {
        check_recorded_history(Lang::Rust);
    }

    /// `notes` with its encrypted column `column` declared as `declaration`.
    fn notes_tables(
        column: &str,
        declaration: serde_json::Value,
        indexes: &[&str],
    ) -> serde_json::Value {
        serde_json::json!({ "notes": {
            "columns": { "title": "string", "rank": "int", column: "bytes" },
            "indexes": indexes,
            "encryption": { "space": "id", "scope": "notes", "columns": { column: declaration } }
        } })
    }

    fn sealed(variants: &[&str]) -> serde_json::Value {
        serde_json::json!({ "type": { "enum": variants }, "sealedType": { "enum": ["a"] } })
    }

    fn write_app(path: &Path, app: serde_json::Value) {
        std::fs::write(path, app.to_string()).unwrap();
    }

    /// Both commands refuse the app file as it is, naming `column` (and
    /// `reason`, when given), and leave the bindings as they were.
    fn assert_refused(
        dir: &Path,
        langs: &[Selected],
        column: &str,
        reason: Option<&str>,
        bindings: &[u8],
    ) {
        for error in [
            migrations_create(dir, langs, "edit").unwrap_err(),
            generate(dir, langs, false).unwrap_err(),
            generate(dir, langs, true).unwrap_err(),
        ] {
            assert!(error.contains(column), "{error}");
            if let Some(reason) = reason {
                assert!(error.contains(reason), "{reason:?} in {error}");
            }
        }
        assert_eq!(
            std::fs::read(dir.join(Lang::Rust.file())).unwrap(),
            bindings
        );
    }

    /// Both commands accept the app file as it is and regenerate the bindings.
    /// `migrations create` writes no version or migration: at most it moves
    /// the app to the newest system policies, as every run does, and then
    /// has already regenerated them.
    fn assert_accepted(dir: &Path, langs: &[Selected]) {
        let read = || -> serde_json::Value {
            serde_json::from_slice(&std::fs::read(dir.join(APP_FILE)).unwrap()).unwrap()
        };
        let without_policies = |mut app: serde_json::Value| {
            if let Some(settings) = app
                .get_mut("encryption")
                .and_then(serde_json::Value::as_object_mut)
            {
                settings.remove("systemPolicies");
                if settings.is_empty() {
                    app.as_object_mut().unwrap().remove("encryption");
                }
            }
            app
        };
        let before = read();
        let created = migrations_create(dir, langs, "edit").unwrap();
        assert_eq!(without_policies(read()), without_policies(before));
        let generated = generate(dir, langs, false).unwrap();
        if created.changed {
            assert_eq!(generated.current, [Lang::Rust.file()]);
        } else {
            assert_eq!(generated.written, [Lang::Rust.file()]);
        }
        generate(dir, langs, true).unwrap();
    }

    /// Alice adds an index. Both commands apply the rules for sibling
    /// versions to the columns whose storage stays the same.
    #[test]
    fn an_index_edit_checks_sibling_encryption() {
        use serde_json::json;

        let string = json!({"detail": "string?"});
        let empty = json!({});
        let enum_columns = |variants: &[&str]| json!({"detail": sealed(variants)});
        // `Ok(())`: accepted. `Err(reason)`: refused, naming notes.detail
        // and `reason` when there is one.
        type Case<'a> = (
            serde_json::Value,
            serde_json::Value,
            &'a [&'a str],
            &'a [&'a str],
            Result<(), Option<&'a str>>,
        );
        let cases: [Case; 7] = [
            (
                string.clone(),
                empty.clone(),
                &[],
                &[],
                Err(Some("holds ciphertext")),
            ),
            (
                string.clone(),
                string.clone(),
                &["detail"],
                &[],
                Err(Some("token column __e2ee_eq_detail stays")),
            ),
            (empty, string.clone(), &[], &[], Err(Some("held plaintext"))),
            (string, json!({"detail": "int?"}), &[], &[], Err(None)),
            (
                enum_columns(&["a", "b"]),
                enum_columns(&["a", "c"]),
                &[],
                &[],
                Err(None),
            ),
            (
                enum_columns(&["a", "b"]),
                enum_columns(&["a"]),
                &[],
                &[],
                Ok(()),
            ),
            (
                enum_columns(&["a", "b"]),
                enum_columns(&["a", "b", "c"]),
                &[],
                &[],
                Ok(()),
            ),
        ];
        let app = |columns, equality: &[&str], indexes: &[&str]| {
            json!({
                "format": 1,
                "tables": { "notes": {
                    "columns": { "title": "string", "detail": "bytes", "__e2ee_eq_detail": "bytes" },
                    "encryption": { "space": "id", "scope": "notes", "columns": columns, "equality": equality },
                    "indexes": indexes,
                } }
            })
        };
        for (old, new, old_eq, new_eq, expected) in cases {
            let dir = dir();
            let langs = [Lang::Rust.into()];
            let path = dir.join(APP_FILE);
            write_app(&path, app(old, old_eq, &[]));
            generate(&dir, &langs, false).unwrap();
            let original = std::fs::read(dir.join(Lang::Rust.file())).unwrap();
            write_app(&path, app(new, new_eq, &["title"]));
            match expected {
                Ok(()) => assert_accepted(&dir, &langs),
                Err(reason) => assert_refused(&dir, &langs, "notes.detail", reason, &original),
            }
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    /// Alice ships `[a,b]` from the root's `[a]`, under `column` when her
    /// migration renames `detail`. Then her file leads from the root to
    /// `current` on another branch and keeps the shipped version in history.
    fn branch_from_the_root(column: &str, current: serde_json::Value) -> (PathBuf, Vec<u8>) {
        let dir = dir();
        let langs = [Lang::Rust.into()];
        let path = dir.join(APP_FILE);
        let root = notes_tables("detail", serde_json::json!({ "enum": ["a"] }), &[]);
        let shipped = notes_tables(column, sealed(&["a", "b"]), &["title"]);
        let mut to_shipped = serde_json::json!({ "from": "root" });
        if column != "detail" {
            to_shipped["migrate"] =
                serde_json::json!({ "notes": { column: { "renameFrom": "detail" } } });
        }
        write_app(
            &path,
            serde_json::json!({
                "format": 1,
                "tables": shipped,
                "history": { "root": { "tables": root } },
                "migrations": [to_shipped],
            }),
        );
        generate(&dir, &langs, false).unwrap();
        let original = std::fs::read(dir.join(Lang::Rust.file())).unwrap();
        to_shipped["to"] = "shipped".into();
        write_app(
            &path,
            serde_json::json!({
                "format": 1,
                "tables": current,
                "history": { "root": { "tables": root }, "shipped": { "tables": shipped } },
                "migrations": [to_shipped, { "from": "root" }],
            }),
        );
        (dir, original)
    }

    /// The current version is a sibling of the shipped one: it may extend
    /// `[a,b]` but not diverge from it.
    #[test]
    fn a_parallel_branch_is_checked_against_the_shipped_version() {
        let langs = [Lang::Rust.into()];
        let (dir, _) = branch_from_the_root(
            "detail",
            notes_tables("detail", sealed(&["a", "b", "c"]), &["rank"]),
        );
        assert_accepted(&dir, &langs);
        std::fs::remove_dir_all(dir).unwrap();

        let (dir, original) = branch_from_the_root(
            "detail",
            notes_tables("detail", sealed(&["a", "c"]), &["rank"]),
        );
        assert_refused(&dir, &langs, "notes.detail", None, &original);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The shipped branch renamed `detail` to `body`: they are one stored column.
    #[test]
    fn a_parallel_branch_follows_a_rename_on_the_other_branch() {
        let langs = [Lang::Rust.into()];
        let (dir, original) = branch_from_the_root(
            "body",
            notes_tables("detail", sealed(&["a", "c"]), &["rank"]),
        );
        assert_refused(&dir, &langs, "notes.detail", None, &original);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Alice's sibling migrations both add the same space reference to plain notes.
    #[test]
    fn sibling_branches_can_introduce_the_same_space() {
        let dir = dir();
        let langs = [Lang::Rust.into()];
        let path = dir.join(APP_FILE);
        let root = serde_json::json!({
            "rooms": { "columns": { "name": "string" } }, "notes": { "columns": { "title": "string" } }
        });
        let mut shipped = root.clone();
        shipped["notes"]["columns"]["roomId"] =
            serde_json::json!({ "type": "uuid?", "references": "rooms" });
        shipped["notes"]["columns"]["detail"] = "bytes".into();
        shipped["notes"]["encryption"] = serde_json::json!({
            "space": "roomId", "scope": "rooms", "columns": { "detail": "string?" }
        });
        let mut current = shipped.clone();
        current["notes"]["indexes"] = serde_json::json!(["title"]);
        let add = serde_json::json!({ "notes": {
            "roomId": { "add": "uuid", "default": null }, "detail": { "add": "bytes", "default": "" }
        } });
        write_app(
            &path,
            serde_json::json!({
                "format": 1, "tables": shipped, "history": { "root": { "tables": root } },
                "migrations": [{ "from": "root", "migrate": add }]
            }),
        );
        generate(&dir, &langs, false).unwrap();
        write_app(
            &path,
            serde_json::json!({
                "format": 1, "tables": current,
                "history": { "root": { "tables": root }, "shipped": { "tables": shipped } },
                "migrations": [{ "from": "root", "to": "shipped", "migrate": add }, { "from": "root", "migrate": add }]
            }),
        );
        assert_accepted(&dir, &langs);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Alice's divergent sibling remains incompatible when another branch forks and rejoins.
    #[test]
    fn sibling_branches_are_checked_beside_a_diamond() {
        let (dir, original) = branch_from_the_root(
            "detail",
            notes_tables("detail", sealed(&["a", "c"]), &["rank"]),
        );
        let path = dir.join(APP_FILE);
        let mut app: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        for (name, rank) in [("left", 1), ("right", 2), ("joined", 3)] {
            let mut version = app["history"]["root"].clone();
            version["tables"]["notes"]["columns"]["rank"] =
                serde_json::json!({ "type": "int", "default": rank });
            app["history"][name] = version;
        }
        for (from, to) in [
            ("root", "left"),
            ("root", "right"),
            ("left", "joined"),
            ("right", "joined"),
        ] {
            app["migrations"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({ "from": from, "to": to }));
        }
        write_app(&path, app);
        assert_refused(
            &dir,
            &[Lang::Rust.into()],
            "only appending enum variants",
            None,
            &original,
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Bindings headed as before alpha.66 still read: `--check` passes on
    /// them, and plain `generate` rewrites them with today's header.
    #[test]
    fn bindings_with_the_old_header_stay_current_until_generate_rewrites_them() {
        let dir = dir();
        std::fs::write(dir.join(APP_FILE), V1).unwrap();
        for (lang, old, new) in [
            (
                Lang::TypeScript,
                crate::ts::LEGACY_HEADER,
                crate::ts::HEADER,
            ),
            (Lang::Rust, crate::rust::LEGACY_HEADER, crate::rust::HEADER),
            (
                Lang::Swift,
                crate::swift::LEGACY_HEADER,
                crate::swift::HEADER,
            ),
            (
                Lang::Kotlin,
                crate::kotlin::LEGACY_HEADER,
                crate::kotlin::HEADER,
            ),
            (Lang::Go, crate::go::LEGACY_HEADER, crate::go::HEADER),
        ] {
            generate(&dir, &[lang.into()], false).unwrap();
            let path = dir.join(lang.file());
            let written = std::fs::read_to_string(&path).unwrap();
            assert!(written.starts_with(new), "{lang:?}");
            assert!(written.contains(crate::EDIT_NOTE), "{lang:?}");
            let mut legacy = written.replacen(new, old, 1).replacen(
                crate::EDIT_NOTE,
                "Regenerate it after changing jazz.app.json.",
                1,
            );
            // An older generator recorded the digest of what it wrote.
            if let Some(digest) = bindings::output_digest(lang, &written) {
                legacy = legacy.replacen(&digest, "0123456789abcdef", 1);
            }
            std::fs::write(&path, &legacy).unwrap();
            let checked = generate(&dir, &[lang.into()], true).unwrap();
            assert_eq!(checked.current, vec![lang.file().to_string()], "{lang:?}");
            let outcome = generate(&dir, &[lang.into()], false).unwrap();
            assert_eq!(outcome.written, vec![lang.file().to_string()], "{lang:?}");
            assert_eq!(std::fs::read_to_string(&path).unwrap(), written, "{lang:?}");
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Plain `generate` rewrites TS bindings an older generator wrote (another
    /// output digest) and keeps ones a formatter reformatted (the same
    /// digest); `--check` passes on both, as their source and format match.
    #[test]
    fn generate_rewrites_what_the_generator_now_writes_differently() {
        let dir = dir();
        std::fs::write(dir.join(APP_FILE), V1).unwrap();
        let ts = Lang::TypeScript;
        generate(&dir, &[ts.into()], false).unwrap();
        let path = dir.join(ts.file());
        let written = std::fs::read_to_string(&path).unwrap();
        let digest = bindings::output_digest(ts, &written).unwrap();

        // Reformatted: kept.
        let reformatted = written.replace("\n\n", "\n\n\n");
        std::fs::write(&path, &reformatted).unwrap();
        let outcome = generate(&dir, &[ts.into()], false).unwrap();
        assert_eq!(outcome.current, vec![ts.file().to_string()]);
        assert!(outcome.written.is_empty());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), reformatted);

        // From an older generator (another digest, or none yet): `--check`
        // passes, plain `generate` rewrites it.
        for older in [
            written.replace(&digest, "0123456789abcdef"),
            written.replace(&format!(" Output {digest}."), ""),
        ] {
            std::fs::write(&path, &older).unwrap();
            assert!(
                generate(&dir, &[ts.into()], true)
                    .unwrap()
                    .written
                    .is_empty()
            );
            let outcome = generate(&dir, &[ts.into()], false).unwrap();
            assert_eq!(outcome.written, vec![ts.file().to_string()]);
            assert!(
                outcome
                    .notes
                    .iter()
                    .any(|n| n.contains("generates it differently")),
                "{outcome:?}"
            );
            assert_eq!(std::fs::read_to_string(&path).unwrap(), written);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn generate_writes_checks_and_refuses_an_unmigrated_edit() {
        let dir = dir();
        std::fs::write(dir.join(APP_FILE), V1).unwrap();
        let ts = Lang::TypeScript;
        // No bindings: --check refuses, generate writes them.
        assert!(
            generate(&dir, &[ts.into()], true)
                .unwrap_err()
                .contains("run `npx jazz-tools generate`")
        );
        generate(&dir, &[ts.into()], false).unwrap();
        generate(&dir, &[ts.into()], true).unwrap();
        // Reformatting the bindings doesn't make them stale.
        let path = dir.join(ts.file());
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(
            &path,
            text.replace("  readonly id: string;", "    readonly id: string;"),
        )
        .unwrap();
        generate(&dir, &[ts.into()], true).unwrap();
        // Editing `tables` needs a migration first, and generate leaves the
        // bindings alone until there is one.
        std::fs::write(dir.join(APP_FILE), V2).unwrap();
        let before = std::fs::read_to_string(&path).unwrap();
        let error = generate(&dir, &[ts.into()], false).unwrap_err();
        assert!(error.contains("migrations create --name"), "{error}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), before);
        let outcome = migrations_create(&dir, &[ts.into()], "done-flag").unwrap();
        assert!(
            outcome
                .notes
                .iter()
                .any(|n| n.contains("wrote migration `done-flag`")),
            "{outcome:?}"
        );
        generate(&dir, &[ts.into()], true).unwrap();
        // A permissions file is checked too.
        std::fs::write(
            dir.join(PERMISSIONS_FILE),
            r#"{ "format": 1, "tables": { "todo": {} } }"#,
        )
        .unwrap();
        let error = generate(&dir, &[ts.into()], true).unwrap_err();
        assert!(error.contains("did you mean `todos`?"), "{error}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// `--effect-schema` writes the Effect Schemas the first time; after that
    /// their presence keeps them current and `--check` checks them.
    #[test]
    fn effect_schemas_are_opt_in_then_kept_current() {
        let dir = dir();
        std::fs::write(dir.join(APP_FILE), V1).unwrap();
        let ts = [Lang::TypeScript.into()];
        let path = dir.join(effect::FILE);
        // Not asked for: not written, not checked.
        generate(&dir, &ts, false).unwrap();
        assert!(!path.exists());
        generate(&dir, &ts, true).unwrap();
        // Asked for: `--check` refuses their absence, `generate` writes them.
        let error = generate_with(&dir, &ts, true, true).unwrap_err();
        assert_eq!(
            &*error,
            "no jazz.effect.generated.ts: run `npx jazz-tools generate --effect-schema`"
        );
        let outcome = generate_with(&dir, &ts, false, true).unwrap();
        assert_eq!(outcome.written, vec![effect::FILE.to_string()]);
        assert_eq!(outcome.current, vec![Lang::TypeScript.file().to_string()]);
        let written = std::fs::read_to_string(&path).unwrap();
        assert!(written.starts_with(effect::HEADER));
        // From now on plain `generate` and `--check` see them.
        let checked = generate(&dir, &ts, true).unwrap();
        assert!(
            checked.current.contains(&effect::FILE.to_string()),
            "{checked:?}"
        );
        // Reformatted: kept.
        let reformatted = written.replace("\n\n", "\n\n\n");
        std::fs::write(&path, &reformatted).unwrap();
        let outcome = generate(&dir, &ts, false).unwrap();
        assert!(outcome.written.is_empty(), "{outcome:?}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), reformatted);
        // Another language's run leaves them alone, and can't ask for them.
        std::fs::write(dir.join("Cargo.toml"), RUST_APP).unwrap();
        let rust = [Lang::Rust.into()];
        generate(&dir, &rust, false).unwrap();
        generate(&dir, &rust, true).unwrap();
        assert!(
            generate_with(&dir, &rust, false, true)
                .unwrap_err()
                .contains("pass --lang ts")
        );
        // A schema edit without a migration is refused before they're touched.
        std::fs::write(dir.join(APP_FILE), V2).unwrap();
        assert!(
            generate(&dir, &ts, false)
                .unwrap_err()
                .contains("migrations create")
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), reformatted);
        // `migrations create` regenerates them with the bindings.
        let outcome = migrations_create(&dir, &ts, "done-flag").unwrap();
        assert!(
            outcome.written.contains(&effect::FILE.to_string()),
            "{outcome:?}"
        );
        assert!(std::fs::read_to_string(&path).unwrap().contains("done: "));
        generate(&dir, &ts, true).unwrap();
        // Out of date (another app file): `--check` refuses, `generate` rewrites.
        std::fs::write(&path, &written).unwrap();
        let error = generate(&dir, &ts, true).unwrap_err();
        assert!(error.contains("Effect Schemas out of date"), "{error}");
        let outcome = generate(&dir, &ts, false).unwrap();
        assert_eq!(outcome.written, vec![effect::FILE.to_string()]);
        generate(&dir, &ts, true).unwrap();
        // Edited past reading: `--check` refuses, `generate` replaces it.
        std::fs::write(&path, "export const Todo = 1;\n").unwrap();
        assert!(
            generate(&dir, &ts, true)
                .unwrap_err()
                .contains("not a module jazz-tools generated")
        );
        let outcome = generate(&dir, &ts, false).unwrap();
        assert!(
            outcome
                .warnings
                .iter()
                .any(|w| w.contains("regenerating it")),
            "{outcome:?}"
        );
        generate(&dir, &ts, true).unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn migrations_create_lists_the_todos_it_leaves() {
        let dir = dir();
        std::fs::write(dir.join(APP_FILE), V1).unwrap();
        generate(&dir, &[Lang::TypeScript.into()], false).unwrap();
        std::fs::write(
            dir.join(APP_FILE),
            r#"{ "format": 1, "tables": { "todos": { "columns": { "title": "string", "owner": "uuid" } } } }"#,
        )
        .unwrap();
        let outcome = migrations_create(&dir, &[Lang::TypeScript.into()], "owner").unwrap();
        assert!(
            outcome.notes.iter().any(|n| n.contains("resolve 1 TODO")),
            "{outcome:?}"
        );
        assert!(
            outcome
                .notes
                .iter()
                .any(|n| n == "  migrations[0].migrate.todos.owner.default"),
            "{outcome:?}"
        );
        let error = generate(&dir, &[Lang::TypeScript.into()], false).unwrap_err();
        assert!(error.contains("1 unresolved TODO"), "{error}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn languages_come_from_the_files_beside_the_app() {
        let dir = dir();
        let error = languages(&dir, &[]).unwrap_err();
        assert!(error.contains("pass --lang"), "{error}");
        std::fs::write(dir.join("package.json"), "{}").unwrap();
        assert_eq!(
            languages(&dir, &[]).unwrap(),
            vec![Selected {
                lang: Lang::TypeScript,
                detected: true
            }]
        );
        // A workspace root's Cargo.toml beside a TS app is not a Rust app.
        std::fs::write(
            dir.join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/*\"]\n",
        )
        .unwrap();
        assert_eq!(languages(&dir, &[]).unwrap().len(), 1);
        std::fs::write(dir.join(APP_FILE), V1).unwrap();
        generate(&dir, &languages(&dir, &[]).unwrap(), false).unwrap();
        generate(&dir, &languages(&dir, &[]).unwrap(), true).unwrap();
        assert!(!dir.join(Lang::Rust.file()).exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_kotlin_app_is_found_by_either_build_script() {
        let dir = dir();
        let kotlin =
            || languages(&dir, &[]).map(|l| l.iter().any(|s| s.lang == Lang::Kotlin && s.detected));
        // Groovy, as an Android app's on Maven Central.
        std::fs::write(
            dir.join("build.gradle"),
            "dependencies {\n    implementation 'tools.jazz:jazz-kotlin-android:2.0.0-alpha.66'\n}\n",
        )
        .unwrap();
        assert_eq!(kotlin(), Ok(true));
        // A Kotlin DSL script beside it that doesn't depend on jazz-kotlin
        // doesn't hide it.
        std::fs::write(
            dir.join("build.gradle.kts"),
            "plugins { kotlin(\"jvm\") }\n",
        )
        .unwrap();
        assert_eq!(kotlin(), Ok(true));
        std::fs::write(dir.join("build.gradle"), "plugins { id 'java' }\n").unwrap();
        assert!(kotlin().is_err_and(|e| e.contains("build.gradle.kts or build.gradle")));
        std::fs::remove_dir_all(dir).unwrap();
    }

    const RUST_APP: &str =
        "[package]\nname = \"todos\"\n\n[dependencies]\njazz-app-support = \"0.1\"\n";

    #[test]
    fn a_rust_app_generates_checks_and_migrates() {
        let dir = dir();
        std::fs::write(dir.join(APP_FILE), V1).unwrap();
        std::fs::write(dir.join("Cargo.toml"), RUST_APP).unwrap();
        let langs = languages(&dir, &[]).unwrap();
        assert_eq!(
            langs.iter().map(|s| s.lang).collect::<Vec<_>>(),
            [Lang::Rust]
        );
        assert!(
            generate(&dir, &langs, true)
                .unwrap_err()
                .contains("src/jazz_app.rs")
        );
        generate(&dir, &langs, false).unwrap();
        assert!(dir.join("src/jazz_app.rs").exists());
        // Committed bindings: no longer only detected.
        let langs = languages(&dir, &[]).unwrap();
        generate(&dir, &langs, true).unwrap();
        // The Rust bindings hold the version to migrate from.
        std::fs::write(dir.join(APP_FILE), V2).unwrap();
        assert!(
            generate(&dir, &langs, false)
                .unwrap_err()
                .contains("migrations create")
        );
        let outcome = migrations_create(&dir, &langs, "done-flag").unwrap();
        assert!(
            outcome
                .notes
                .iter()
                .any(|n| n.contains("wrote migration `done-flag`")),
            "{outcome:?}"
        );
        generate(&dir, &langs, true).unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_blood_app_is_found_by_its_dependency_on_the_runtime() {
        const PACKAGE: &str = "Package { name: \"todo\", deps: [Dep { name: \"jazz\" }] }\n";
        let dir = dir();
        std::fs::write(dir.join(APP_FILE), V1).unwrap();
        std::fs::write(dir.join("package.blood"), "Package { name: \"todo\" }\n").unwrap();
        assert!(
            languages(&dir, &[])
                .unwrap_err()
                .contains("a package.blood depending on jazz")
        );
        std::fs::write(dir.join("package.blood"), PACKAGE).unwrap();
        let langs = languages(&dir, &[]).unwrap();
        assert_eq!(
            langs,
            [Selected {
                lang: Lang::Blood,
                detected: true
            }]
        );
        let outcome = generate(&dir, &langs, false).unwrap();
        assert_eq!(outcome.written, ["jazz_app.blood"]);
        generate(&dir, &langs, true).unwrap();

        // What Blood can't bind is skipped beside another language, and an
        // error where Blood was asked for.
        std::fs::remove_file(dir.join("jazz_app.blood")).unwrap();
        std::fs::write(dir.join(APP_FILE), V1.replace("title", "query")).unwrap();
        std::fs::write(dir.join("package.json"), "{}").unwrap();
        let langs = languages(&dir, &[]).unwrap();
        let outcome = generate(&dir, &langs, false).unwrap();
        assert_eq!(outcome.written, ["jazz.generated.ts"]);
        assert!(
            outcome.warnings.iter().any(|w| w.contains("`todos.query`")),
            "{outcome:?}"
        );
        assert!(!dir.join("jazz_app.blood").exists());
        assert!(
            generate(&dir, &[Lang::Blood.into()], false)
                .unwrap_err()
                .contains("`todos.query`")
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Two enum values Rust names alike, which TS bindings express and Rust
    /// bindings refuse.
    const RUST_UNSUPPORTED: &str = r#"{ "format": 1, "tables": { "todos": { "columns": { "status": { "enum": ["in-progress", "in_progress"] } } } } }"#;

    #[test]
    fn a_language_found_only_by_its_marker_is_skipped_where_unsupported() {
        let dir = dir();
        std::fs::write(dir.join(APP_FILE), RUST_UNSUPPORTED).unwrap();
        std::fs::write(dir.join("package.json"), "{}").unwrap();
        std::fs::write(dir.join("Cargo.toml"), RUST_APP).unwrap();
        let langs = languages(&dir, &[]).unwrap();
        assert_eq!(langs.len(), 2);
        let outcome = generate(&dir, &langs, false).unwrap();
        assert!(
            outcome
                .warnings
                .iter()
                .any(|w| w.contains("skipped") && w.contains("Rust variant")),
            "{outcome:?}"
        );
        assert!(dir.join(Lang::TypeScript.file()).exists());
        assert!(!dir.join(Lang::Rust.file()).exists());
        generate(&dir, &languages(&dir, &[]).unwrap(), true).unwrap();
        // Asked for, it is an error, and nothing is written.
        std::fs::remove_file(dir.join(Lang::TypeScript.file())).unwrap();
        let error =
            generate(&dir, &[Lang::TypeScript.into(), Lang::Rust.into()], false).unwrap_err();
        assert!(error.contains("Rust variant"), "{error}");
        assert!(!dir.join(Lang::TypeScript.file()).exists());
        // The only language found can't be skipped.
        std::fs::remove_file(dir.join("package.json")).unwrap();
        let error = generate(&dir, &languages(&dir, &[]).unwrap(), false).unwrap_err();
        assert!(error.contains("Rust variant"), "{error}");
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod layout_tests {
    use super::*;

    #[test]
    fn messages_show_paths_below_the_current_directory_relative_to_it() {
        let cwd = std::env::current_dir().unwrap();
        assert_eq!(
            shown(&cwd.join("app").join("jazz.generated.ts")),
            format!("app{}jazz.generated.ts", std::path::MAIN_SEPARATOR)
        );
        assert_eq!(shown(&cwd), ".");
        let outside = Path::new("/elsewhere/jazz.app.json");
        if !outside.starts_with(&cwd) {
            assert_eq!(shown(outside), "/elsewhere/jazz.app.json");
        }
    }

    /// A TS app's files may sit in `src/` or `src/lib/` of the package whose
    /// `package.json` says it's TS, where the npm CLI finds them.
    #[test]
    fn a_ts_app_is_found_from_its_package_above_src() {
        let root = std::env::temp_dir().join(format!("jazz-codegen-layout-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        for dir in ["src", "src/lib"] {
            let dir = root.join(dir);
            std::fs::create_dir_all(&dir).unwrap();
            assert!(languages(&dir, &[]).is_err(), "no package.json yet");
        }
        std::fs::write(root.join("package.json"), "{}").unwrap();
        for dir in ["", "src", "src/lib"] {
            assert_eq!(
                languages(&root.join(dir), &[]).unwrap(),
                vec![Selected {
                    lang: Lang::TypeScript,
                    detected: true
                }],
                "{dir}"
            );
        }
        // Only those: a package two levels up of another directory isn't.
        let other = root.join("src/other");
        std::fs::create_dir_all(&other).unwrap();
        assert!(languages(&other, &[]).is_err());
        // The npm CLI's fallback applies there, but not beside another
        // language's manifest.
        assert_eq!(
            languages_or(&other, &[], Some(Lang::TypeScript)).unwrap(),
            vec![Selected::from(Lang::TypeScript)]
        );
        for manifest in [
            "Package.swift",
            "build.gradle.kts",
            "go.mod",
            "package.blood",
        ] {
            std::fs::write(other.join(manifest), "").unwrap();
            assert!(
                languages_or(&other, &[], Some(Lang::TypeScript)).is_err(),
                "{manifest}"
            );
            std::fs::remove_file(other.join(manifest)).unwrap();
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}
