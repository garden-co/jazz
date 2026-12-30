//! Links the SQLite that `sqlite/build.sh` built.
use std::{env, path::Path};

fn main() {
    let lib = Path::new(&env::var("CARGO_MANIFEST_DIR").unwrap()).join("../blood/lib");
    let name = if env::var("CARGO_CFG_TARGET_FAMILY").unwrap() == "wasm" {
        "sqlite3wasm"
    } else {
        "sqlite3native"
    };
    println!(
        "cargo::rerun-if-changed={}",
        lib.join(format!("lib{name}.a")).display()
    );
    println!("cargo::rustc-link-search=native={}", lib.display());
    println!("cargo::rustc-link-lib=static={name}");
}
