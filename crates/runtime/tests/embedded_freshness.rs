//! The runtime build script refuses a development build whose embedded Portal
//! or Console was built from other sources than the current ones.
//!
//! Each test builds a small package with the runtime's own `build.rs` in a
//! scratch repository, its fingerprints written by the same
//! `ts/tools/embedded_fingerprint.ts` the asset builds use.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn workspace() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// A scratch repository holding a package built by the runtime's build
/// script, with one Portal and one Console source file.
fn fixture(git: bool) -> tempfile::TempDir {
    let root = tempfile::tempdir().expect("fixture directory");
    let package = root.path().join("crates/runtime");
    fs::create_dir_all(package.join("src")).unwrap();
    fs::create_dir_all(package.join("generated/portal")).unwrap();
    fs::create_dir_all(package.join("generated/web")).unwrap();
    fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("build.rs"),
        package.join("build.rs"),
    )
    .unwrap();
    // The workspace lock pins the build script's dependencies to versions
    // already downloaded, so the fixture builds offline.
    fs::copy(workspace().join("Cargo.lock"), package.join("Cargo.lock")).unwrap();
    fs::write(
        package.join("Cargo.toml"),
        "[package]\nname = \"embedded-freshness-fixture\"\nversion = \"0.0.0\"\n\
        edition = \"2021\"\n\n[workspace]\n\n[build-dependencies]\nsha2 = \"0.11.1\"\n",
    )
    .unwrap();
    fs::write(package.join("src/lib.rs"), "").unwrap();
    fs::write(package.join("generated/portal/index.html"), "portal").unwrap();
    fs::write(package.join("generated/web/index.html"), "console").unwrap();
    for app in ["portal", "web"] {
        fs::create_dir_all(root.path().join(app).join("src")).unwrap();
        fs::write(root.path().join(app).join("src/main.js"), app).unwrap();
    }
    if git {
        let init = Command::new("git")
            .args(["init", "--quiet"])
            .arg(root.path())
            .status()
            .unwrap();
        assert!(init.success());
    }
    root
}

/// Records the current sources as the ones the embedded apps were built from.
fn fingerprint_with_generated(root: &Path, web_generated: &[&str]) {
    let producer = workspace().join("ts/tools/embedded_fingerprint.ts");
    let generated_json = format!(
        "[{}]",
        web_generated
            .iter()
            .map(|entry| format!("{entry:?}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let script = format!(
        "import {{ sourceFingerprint, writeFingerprint }} from {producer:?};\n\
        const root = {root:?};\n\
        const webGenerated = {generated_json};\n\
        writeFingerprint(sourceFingerprint(root, [\"portal/src\"]), [\"portal/src\"], \
        `${{root}}/crates/runtime/generated/portal.fingerprint`);\n\
        writeFingerprint(sourceFingerprint(root, [\"web/src\"], webGenerated), [\"web/src\"], \
        `${{root}}/crates/runtime/generated/web.fingerprint`, webGenerated);\n",
        producer = producer.canonicalize().unwrap().display().to_string(),
        root = root.display().to_string(),
    );
    let output = Command::new("node")
        .args(["--input-type=module", "--eval", &script])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
}

fn fingerprint(root: &Path) {
    fingerprint_with_generated(root, &[]);
}

fn build(root: &Path) -> Output {
    let package = root.join("crates/runtime");
    Command::new(option_env!("CARGO").unwrap_or("cargo"))
        .args(["build", "--offline", "--quiet", "--manifest-path"])
        .arg(package.join("Cargo.toml"))
        .env("CARGO_TARGET_DIR", root.join("target"))
        .output()
        .unwrap()
}

fn report(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn a_source_file_added_after_the_asset_build_refuses_the_next_build() {
    let root = fixture(true);
    fingerprint(root.path());
    let built = build(root.path());
    assert!(built.status.success(), "{}", report(&built));

    // Only a new file: no file the last build read changed.
    fs::write(root.path().join("portal/src/added.js"), "added").unwrap();
    let stale = build(root.path());
    assert!(
        !stale.status.success(),
        "a build with a new Portal source and the old assets succeeded"
    );

    // Rebuilding the assets records the new file, and the build goes on.
    fingerprint(root.path());
    let rebuilt = build(root.path());
    assert!(rebuilt.status.success(), "{}", report(&rebuilt));
}

#[test]
fn assets_built_from_a_source_tree_without_git_are_embedded() {
    // As in an unpacked source archive: nothing can list the sources, so the
    // asset build and the build script both skip the check.
    let root = fixture(false);
    fingerprint(root.path());
    let built = build(root.path());
    assert!(built.status.success(), "{}", report(&built));
}

#[test]
fn a_generated_input_change_refuses_the_next_build() {
    let root = fixture(true);
    fs::write(root.path().join(".gitignore"), "web/trellis/\n").unwrap();
    fs::create_dir_all(root.path().join("web/trellis")).unwrap();
    fs::write(
        root.path().join("web/trellis/api.ts"),
        "export const v = 1;",
    )
    .unwrap();
    fs::write(root.path().join("web/trellis/.input-sha256"), "stamp\n").unwrap();
    fingerprint_with_generated(root.path(), &["web/trellis"]);
    fs::remove_file(root.path().join("web/trellis/.input-sha256")).unwrap();
    let built = build(root.path());
    assert!(built.status.success(), "{}", report(&built));

    fs::write(
        root.path().join("web/trellis/api.ts"),
        "export const v = 2;",
    )
    .unwrap();
    let stale = build(root.path());
    assert!(
        !stale.status.success(),
        "a build with modified generated Console inputs and the old assets succeeded"
    );

    fingerprint_with_generated(root.path(), &["web/trellis"]);
    let rebuilt = build(root.path());
    assert!(rebuilt.status.success(), "{}", report(&rebuilt));
}

fn find_build_file(target_dir: &Path, candidates: &[&str]) -> PathBuf {
    let build_root = target_dir.join("debug/build");
    for entry in fs::read_dir(&build_root).unwrap() {
        let path = entry.unwrap().path();
        let Some(dir) = path.file_name().map(|dir| dir.to_string_lossy()) else {
            continue;
        };
        if dir == "embedded-freshness-fixture" {
            // Cargo 1.100+ stores each fingerprint under `<pkg>/<hash>/`.
            for hash_entry in fs::read_dir(&path).unwrap() {
                let hash_dir = hash_entry.unwrap().path();
                for name in candidates {
                    let candidate = hash_dir.join(name);
                    if candidate.is_file() {
                        return candidate;
                    }
                }
            }
        } else if dir.starts_with("embedded-freshness-fixture-") {
            for name in candidates {
                let candidate = path.join(name);
                if candidate.is_file() {
                    return candidate;
                }
            }
        }
    }
    panic!(
        "missing build file {} under {}",
        candidates.join(" or "),
        build_root.display()
    );
}

#[test]
fn gitignored_non_input_output_does_not_rerun_build_script() {
    let root = fixture(true);
    fs::write(root.path().join(".gitignore"), "web/npm/\n").unwrap();
    fs::create_dir_all(root.path().join("web/npm")).unwrap();
    fs::write(root.path().join("web/npm/bundle.js"), "console.log(1);").unwrap();

    let producer = workspace().join("ts/tools/embedded_fingerprint.ts");
    let script = format!(
        "import {{ sourceFingerprint, writeFingerprint }} from {producer:?};\n\
        const root = {root:?};\n\
        writeFingerprint(sourceFingerprint(root, [\"portal/src\"]), [\"portal/src\"], \
        `${{root}}/crates/runtime/generated/portal.fingerprint`);\n\
        writeFingerprint(sourceFingerprint(root, [\"web\"]), [\"web\"], \
        `${{root}}/crates/runtime/generated/web.fingerprint`);\n",
        producer = producer.canonicalize().unwrap().display().to_string(),
        root = root.path().display().to_string(),
    );
    let output = Command::new("node")
        .args(["--input-type=module", "--eval", &script])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));

    let built = build(root.path());
    assert!(built.status.success(), "{}", report(&built));

    let web_assets = find_build_file(&root.path().join("target"), &["out/web_assets.rs"]);
    let stamp = find_build_file(
        &root.path().join("target"),
        &["run/stdout", "run/invoked.timestamp", "output"],
    );
    let assets_mtime = fs::metadata(&web_assets).unwrap().modified().unwrap();
    let stamp_mtime = fs::metadata(&stamp).unwrap().modified().unwrap();

    std::thread::sleep(std::time::Duration::from_millis(50));
    fs::write(root.path().join("web/npm/bundle.js"), "console.log(2);").unwrap();

    let rebuilt = build(root.path());
    assert!(rebuilt.status.success(), "{}", report(&rebuilt));
    assert_eq!(
        fs::metadata(&web_assets).unwrap().modified().unwrap(),
        assets_mtime,
        "gitignored output rewrote OUT_DIR/web_assets.rs"
    );
    assert_eq!(
        fs::metadata(&stamp).unwrap().modified().unwrap(),
        stamp_mtime,
        "gitignored output triggered build script rerun"
    );
}
