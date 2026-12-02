//! Build script embedding the built-in model binding and build metadata for `trellis`.

use std::path::Path;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=TRELLIS_OFFICIAL_BUILD");
    println!("cargo:rerun-if-env-changed=TRELLIS_BUILD_SHA");

    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").expect("manifest dir");
    let manifest_dir = Path::new(&manifest_dir);
    println!(
        "cargo:rerun-if-changed={}",
        manifest_dir.join("../models/Cargo.toml").display()
    );
    let builtin = trellis_builtin_contracts::compile().expect("compile built-in model snapshot");
    let binding = trellis_codegen_rust::RustModelBinding::from_package_manifest(
        &builtin,
        include_str!("../models/Cargo.toml"),
    )
    .expect("bind built-in model package");
    let output = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("build output"));
    std::fs::write(
        output.join("rust-model-bindings.json"),
        serde_json::to_vec(&[binding]).expect("encode built-in model binding"),
    )
    .expect("write built-in model binding");
    // The built-in package's own files, so the CLI can stand in for the
    // release of it that the Trellis project publishes alongside this build.
    let root = trellis_builtin_contracts::source_root();
    let manifest =
        trellis_idl::project::read_manifest(&root.join("trellis.toml")).expect("built-in manifest");
    let files = std::iter::once("trellis.toml".to_owned())
        .chain(manifest.sources.values().cloned())
        .map(|path| {
            let source = root.join(&path);
            println!("cargo:rerun-if-changed={}", source.display());
            let text = std::fs::read_to_string(source).expect("built-in source");
            (path, text)
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    std::fs::write(
        output.join("builtin-package.json"),
        serde_json::to_vec(&files).expect("encode built-in package files"),
    )
    .expect("write built-in package files");
    println!(
        "cargo:rerun-if-changed={}",
        manifest_dir.join("../../.git/HEAD").display()
    );

    let package_version = std::env::var("CARGO_PKG_VERSION").expect("package version");
    let build_version = build_version(manifest_dir, &package_version);
    println!("cargo:rustc-env=TRELLIS_BUILD_VERSION={build_version}");
}

fn build_version(manifest_dir: &Path, package_version: &str) -> String {
    if std::env::var("TRELLIS_OFFICIAL_BUILD").as_deref() == Ok("1") {
        return package_version.to_string();
    }

    let sha = std::env::var("TRELLIS_BUILD_SHA")
        .ok()
        .map(|value| short_sha(&value))
        .or_else(|| git_output(manifest_dir, &["rev-parse", "--short=12", "HEAD"]))
        .unwrap_or_else(|| "unknown".to_string());

    let dirty = if is_dirty(manifest_dir) { ".dirty" } else { "" };
    format!("{package_version}+local.{sha}{dirty}")
}

fn short_sha(value: &str) -> String {
    value.chars().take(12).collect()
}

fn is_dirty(manifest_dir: &Path) -> bool {
    git_output(manifest_dir, &["status", "--porcelain"]).is_some_and(|output| !output.is_empty())
}

fn git_output(manifest_dir: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(manifest_dir)
        .args(args)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
}
