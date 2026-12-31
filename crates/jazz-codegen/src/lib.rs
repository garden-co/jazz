//! Typed bindings and migration stubs generated from an app's
//! `jazz.app.json` (SPEC §10.10), in every language Jazz binds.
//!
//! - [`model`]: the language-neutral [`App`] every back end reads.
//! - [`ts`]: the TypeScript back end (`jazz.generated.ts`).
//! - [`effect`]: the TS bindings' opt-in Effect Schemas companion
//!   (`jazz.effect.generated.ts`).
//! - [`rust`]: the Rust back end (`src/jazz_app.rs`).
//! - [`swift`]: the Swift back end (`JazzApp.swift`).
//! - [`go`]: the Go back end (`jazzapp/jazz_app.go`).
//! - [`blood`]: the Blood back end (`jazz_app.blood`).
//! - [`migrations`]: `migrations create`, the schema diff and stub writer.
//! - [`bindings`]: what committed bindings record, for staleness checks.
//!
//! A back end is a module with `generate(&App) -> Result<String, CodegenError>`
//! and a [`Lang`] variant. Plain string writers, no templates.

pub mod bindings;
pub mod blood;
pub mod effect;
pub mod go;
mod json_schema;
pub mod kotlin;
pub mod migrations;
pub mod model;
pub mod names;
pub mod project;
pub mod rust;
pub mod swift;
pub mod ts;

use jazz::tools::deployment::artifact::{ArtifactError, json};

pub use model::App;

/// What every language's bindings tell their reader on their second line:
/// an app's one source is its `schema.ts`, from which `generate` writes
/// `jazz.app.json` and every language's bindings.
pub(crate) const EDIT_NOTE: &str = "Edit schema.ts and run `npx jazz-tools generate`.";

/// Why generating was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodegenError {
    message: String,
    unsupported: bool,
    /// The app file asks for system policies newer than this Jazz derives.
    unsupported_system_policies: bool,
}

impl std::error::Error for CodegenError {}

impl std::fmt::Display for CodegenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl CodegenError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            unsupported: false,
            unsupported_system_policies: false,
        }
    }

    /// What isn't supported (yet), as opposed to wrong input.
    pub(crate) fn unsupported(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            unsupported: true,
            unsupported_system_policies: false,
        }
    }

    pub(crate) fn from_artifact(error: ArtifactError) -> Self {
        Self {
            unsupported: error.is_unsupported(),
            unsupported_system_policies: error.kind()
                == jazz::tools::deployment::artifact::ArtifactErrorKind::UnsupportedSystemPolicies,
            message: error.to_string(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// Whether the input is fine but can't be handled yet: bindings give it
    /// `error.code` `JAZZ_APP_FILES_UNSUPPORTED`, as the loaders do.
    pub fn is_unsupported(&self) -> bool {
        self.unsupported
    }

    /// Whether the app file asks for system policies newer than this Jazz
    /// derives: bindings give it `error.code`
    /// `JAZZ_UNSUPPORTED_SYSTEM_POLICIES`, as the loaders do.
    pub fn is_unsupported_system_policies(&self) -> bool {
        self.unsupported_system_policies
    }
}

/// A language bindings are generated in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lang {
    TypeScript,
    Rust,
    Swift,
    Go,
    Kotlin,
    Blood,
}

impl Lang {
    /// From its CLI/napi name: `ts`.
    pub fn parse(name: &str) -> Result<Lang, CodegenError> {
        match name {
            "ts" | "typescript" => Ok(Lang::TypeScript),
            "rust" | "rs" => Ok(Lang::Rust),
            "swift" => Ok(Lang::Swift),
            "kotlin" | "kt" => Ok(Lang::Kotlin),
            "go" | "golang" => Ok(Lang::Go),
            "blood" => Ok(Lang::Blood),
            other => Err(CodegenError::unsupported(format!(
                "generating bindings in `{other}` is not supported yet; supported: ts, rust, swift, kotlin, go, blood"
            ))),
        }
    }

    /// Every language `jazz-tools generate` handles, in that order.
    pub const ALL: &'static [Lang] = &[
        Lang::TypeScript,
        Lang::Rust,
        Lang::Swift,
        Lang::Kotlin,
        Lang::Go,
        Lang::Blood,
    ];

    /// The file whose presence beside `jazz.app.json` says the app is
    /// written in this language, so `validate` writes its bindings.
    pub fn marker(self) -> &'static str {
        match self {
            Lang::TypeScript => "package.json",
            Lang::Rust => "Cargo.toml",
            Lang::Swift => "Package.swift",
            Lang::Go => "go.mod",
            Lang::Kotlin => kotlin::MARKER,
            Lang::Blood => "package.blood",
        }
    }

    /// Whether the app in `dir` (the directory of its `jazz.app.json`) is
    /// written in this language: a TS app has a `package.json`; a Rust app
    /// a `Cargo.toml` with a `[package]` that depends on `jazz-app-support` (a
    /// workspace root or another crate beside a TS app's files is not
    /// one); a Go app a `go.mod` that requires the Go runtime module; a
    /// Blood app a `package.blood` that depends on the Blood runtime.
    /// Committed bindings say so too; the caller checks those.
    pub fn detected_in(self, dir: &std::path::Path) -> bool {
        let marker = dir.join(self.marker());
        match self {
            // The files may sit in `src/` or `src/lib/` of the package, as
            // the npm CLI finds them.
            Lang::TypeScript => {
                marker.exists()
                    || (dir.ends_with("src")
                        && dir.parent().is_some_and(|p| p.join(self.marker()).exists()))
                    || (dir.ends_with("src/lib")
                        && dir
                            .parent()
                            .and_then(|p| p.parent())
                            .is_some_and(|p| p.join(self.marker()).exists()))
            }
            // Either build script, Kotlin DSL or Groovy.
            Lang::Kotlin => [marker, dir.join(kotlin::GROOVY_MARKER)]
                .iter()
                .any(|script| {
                    std::fs::read_to_string(script).is_ok_and(|build| kotlin::is_app_build(&build))
                }),
            Lang::Rust => std::fs::read_to_string(marker)
                .is_ok_and(|manifest| rust::is_app_manifest(&manifest)),
            Lang::Swift => std::fs::read_to_string(marker)
                .is_ok_and(|manifest| swift::is_app_manifest(&manifest)),
            Lang::Go => {
                std::fs::read_to_string(marker).is_ok_and(|go_mod| go::is_app_module(&go_mod))
            }
            Lang::Blood => std::fs::read_to_string(marker)
                .is_ok_and(|manifest| blood::is_app_package(&manifest)),
        }
    }

    /// The version of the bindings' shape this generator writes.
    pub fn format(self) -> u32 {
        match self {
            Lang::TypeScript => ts::FORMAT,
            Lang::Rust => rust::FORMAT,
            Lang::Swift => swift::FORMAT,
            Lang::Go => go::FORMAT,
            Lang::Kotlin => kotlin::FORMAT,
            Lang::Blood => blood::FORMAT,
        }
    }

    /// The file the bindings go in, relative to `jazz.app.json`'s directory.
    pub fn file(self) -> &'static str {
        match self {
            Lang::TypeScript => ts::FILE,
            Lang::Rust => rust::FILE,
            Lang::Swift => swift::FILE,
            Lang::Go => go::FILE,
            Lang::Kotlin => kotlin::FILE,
            Lang::Blood => blood::FILE,
        }
    }
}

/// The bindings for `app_json` (the file's bytes) in `lang`.
pub fn generate(lang: Lang, app_json: &[u8]) -> Result<String, CodegenError> {
    let app = App::load(app_json).map_err(CodegenError::from_artifact)?;
    generate_app(lang, &app)
}

/// The bindings for a loaded `app` in `lang`.
pub fn generate_app(lang: Lang, app: &App) -> Result<String, CodegenError> {
    refuse_stranded(app)?;
    refuse_loop(app)?;
    refuse_second_start(app)?;
    refuse_undone_encryption(app)?;
    match lang {
        Lang::TypeScript => ts::generate(app),
        Lang::Rust => rust::generate(app),
        Lang::Swift => swift::generate(app),
        Lang::Go => go::generate(app),
        Lang::Kotlin => kotlin::generate(app),
        Lang::Blood => blood::generate(app),
    }
}

/// The options `bindApp` takes, as JSON text, without the callbacks: what
/// the TS bindings embed, for tests that define an app inline.
pub fn compile_app(app_json: &[u8]) -> Result<String, CodegenError> {
    let app = App::load(app_json).map_err(CodegenError::from_artifact)?;
    refuse_stranded(&app)?;
    Ok(json::print(&ts::bind_options(&app)))
}

/// Bindings must not ship a version clients couldn't open.
fn refuse_stranded(app: &App) -> Result<(), CodegenError> {
    match app.stranded.as_slice() {
        [] => Ok(()),
        stranded => Err(CodegenError::new(stranded.join("\n"))),
    }
}

/// Refuse a history the deploy would refuse as a cycle (#6777). It counts
/// versions whose rows pass unchanged as one, so undoing an edit together
/// with, say, a column reorder makes a new version and still closes a loop:
/// better refused here than when the server starts.
fn refuse_loop(app: &App) -> Result<(), CodegenError> {
    use jazz::tools::deployment::compatible_form;
    let schemas = &app.compiled.schemas;
    let forms: Vec<_> = schemas.iter().map(|(_, s)| compatible_form(s)).collect();
    // Each version's group: the first version with the same form.
    let group: Vec<usize> = forms
        .iter()
        .map(|form| {
            forms
                .iter()
                .position(|other| other == form)
                .expect("itself")
        })
        .collect();
    let group_of = |hash: &str| {
        let at = schemas.iter().position(|(h, _)| h.to_string() == hash);
        at.map(|at| group[at])
    };
    let edges: Vec<(usize, usize)> = app
        .compiled
        .migrations
        .iter()
        .filter_map(|m| Some((group_of(&m.from_hash)?, group_of(&m.to_hash)?)))
        .filter(|(from, to)| from != to)
        .collect();
    for (first, _) in schemas.iter().enumerate().filter(|(i, _)| group[*i] == *i) {
        let mut reached = vec![false; schemas.len()];
        let mut pending = vec![first];
        while let Some(at) = pending.pop() {
            for (_, to) in edges.iter().filter(|(from, _)| *from == at) {
                if !std::mem::replace(&mut reached[*to], true) {
                    pending.push(*to);
                }
            }
        }
        if !reached[first] {
            continue;
        }
        let last = group.iter().rposition(|g| *g == first).expect("itself");
        let name = |at: usize| schemas[at].0.to_string()[..12].to_string();
        return Err(CodegenError::new(format!(
            "{}: version {} stores its rows as version {} does, but migrations lead from one to \
             the other through a version that doesn't. The server refuses such a history as a \
             cycle and wouldn't start. If `npx jazz-tools migrations create` wrote the migration to \
             version {}, delete that migration and its snapshot (the files in `migrations/` whose \
             names end with {}), then run `npx jazz-tools migrations create` again: it now leads on \
             from the version whose rows the schema has",
            jazz::tools::deployment::artifact::APP_FILE,
            name(last),
            name(first),
            name(last),
            name(last),
        )));
    }
    Ok(())
}

/// Refuse going back to a version from before encryption was added, as the
/// deploy does: that version can't serve encrypted data.
fn refuse_undone_encryption(app: &App) -> Result<(), CodegenError> {
    use jazz::tools::deployment::artifact::{APP_FILE, has_system_tables};
    if has_system_tables(app.compiled.current_schema()) {
        return Ok(());
    }
    let mut later = vec![app.compiled.current.to_string()];
    let mut at = 0;
    while at < later.len() {
        for migration in &app.compiled.migrations {
            if migration.from_hash == later[at] && !later.contains(&migration.to_hash) {
                later.push(migration.to_hash.clone());
            }
        }
        at += 1;
    }
    let encrypted = app
        .compiled
        .schemas
        .iter()
        .find(|(hash, schema)| has_system_tables(schema) && later.contains(&hash.to_string()));
    match encrypted {
        None => Ok(()),
        Some((hash, _)) => Err(CodegenError::new(format!(
            "{APP_FILE}: the current version leads on to version {}, which has encryption. An app \
             can't go back to a version from before encryption: the server refuses it, as that \
             version can't serve encrypted data",
            &hash.to_string()[..12]
        ))),
    }
}

/// Refuse a history with more than one version no migration leads to: the
/// deploy takes exactly one, counting versions with one id as one.
fn refuse_second_start(app: &App) -> Result<(), CodegenError> {
    let schemas = &app.compiled.schemas;
    let ids = schemas
        .iter()
        .map(|(_, schema)| {
            jazz::schema::JazzSchema::new(schema)
                .map(|schema| schema.version_id())
                .map_err(|error| CodegenError::new(error.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let id_of = |hash: &str| {
        let at = schemas.iter().position(|(h, _)| h.to_string() == hash);
        at.map(|at| ids[at])
    };
    let led_to: Vec<_> = app
        .compiled
        .migrations
        .iter()
        .filter_map(|m| Some((id_of(&m.from_hash)?, id_of(&m.to_hash)?)))
        .filter(|(from, to)| from != to)
        .map(|(_, to)| to)
        .collect();
    let starts: Vec<usize> = (0..ids.len())
        .filter(|at| !led_to.contains(&ids[*at]) && !ids[..*at].contains(&ids[*at]))
        .collect();
    let [first, second, ..] = starts[..] else {
        return Ok(());
    };
    let name = |at: usize| schemas[at].0.to_string()[..12].to_string();
    Err(CodegenError::new(format!(
        "{}: no migration leads to version {} or to version {}. The server takes only one first \
         version and wouldn't start. If one of them comes from a merged branch, add the migration \
         that leads to it. If `npx jazz-tools migrations create` just wrote a migration, delete \
         that migration and its snapshot in `migrations/`, then run `npx jazz-tools generate`",
        jazz::tools::deployment::artifact::APP_FILE,
        name(first),
        name(second),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn swift_is_available_from_the_cli() {
        assert_eq!(Lang::parse("swift").unwrap(), Lang::Swift);
        assert!(Lang::ALL.contains(&Lang::Swift));
    }
}
