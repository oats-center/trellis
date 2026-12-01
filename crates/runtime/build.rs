//! Generates the compile-time index for the embedded Trellis web application
//! and refuses a development build whose embedded Portal or Console is stale.

use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use sha2::{Digest, Sha256};

fn collect_files(directory: &Path, skip_hidden: bool, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(directory).expect("read embedded portal directory") {
        let entry = entry.expect("read embedded portal entry");
        // Ignore hidden build stamps/caches inside generated directories so
        // fingerprints stay stable across CI artifact transfers.
        if skip_hidden
            && entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with('.'))
        {
            continue;
        }
        let path = entry.path();
        if path.is_dir() {
            collect_files(&path, skip_hidden, files);
        } else {
            files.push(path);
        }
    }
}

fn generate_index(root: &Path, output_name: &str) {
    println!("cargo:rerun-if-changed={}", root.display());
    let mut files = Vec::new();
    if root.is_dir() {
        collect_files(root, false, &mut files);
    }
    assert!(
        !files.is_empty(),
        "embedded browser assets are missing at {}; run `cargo xtask build` to \
        prepare them instead of invoking cargo directly",
        root.display()
    );
    files.sort();
    let entries = files
        .iter()
        .map(|path| {
            let relative = path
                .strip_prefix(root)
                .expect("embedded application path below root")
                .to_string_lossy()
                .replace('\\', "/");
            format!(
                "({relative:?}, include_bytes!({path:?}).as_slice()),",
                path = path.canonicalize().expect("canonical application path")
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let rendered = format!("&[{entries}]\n");
    let output =
        PathBuf::from(env::var_os("OUT_DIR").expect("build output directory")).join(output_name);
    if fs::read_to_string(&output).ok().as_deref() != Some(rendered.as_str()) {
        fs::write(output, rendered).expect("write embedded application index");
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn emit_rerun_excluding_ignored(repository: &Path, relative: &str, ignored: &BTreeSet<String>) {
    let relative = relative.trim_end_matches('/');
    if relative.is_empty() || ignored.contains(relative) {
        return;
    }
    let full = repository.join(relative);
    if !full.exists() {
        return;
    }
    let prefix = format!("{relative}/");
    if !full.is_dir() || !ignored.iter().any(|entry| entry.starts_with(&prefix)) {
        println!("cargo:rerun-if-changed={}", full.display());
        return;
    }
    let mut entries = fs::read_dir(&full)
        .expect("read embedded source directory")
        .map(|entry| {
            entry
                .expect("read embedded source entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>();
    entries.sort();
    for name in entries {
        if name == ".git" {
            continue;
        }
        let child = format!("{relative}/{name}");
        if ignored.contains(&child) {
            continue;
        }
        let child_path = repository.join(&child);
        if child_path.is_dir() {
            emit_rerun_excluding_ignored(repository, &child, ignored);
        } else if child_path.exists() {
            println!("cargo:rerun-if-changed={}", child_path.display());
        }
    }
}

/// Compares the sources an embedded app was built from with the current ones.
///
/// The asset build (`npm run browser:embedded`) writes `<app>.fingerprint`
/// beside the app: a digest, then the pathspecs and `generated:` entries it
/// covers. `ts/tools/embedded_fingerprint.ts` computes the digest; this
/// recomputes it the same way. A mismatch fails the build, so a development
/// server never serves a Portal or Console older than its sources.
fn check_fresh(repository: &Path, generated: &Path, app: &str) {
    let record = generated.join(format!("{app}.fingerprint"));
    println!("cargo:rerun-if-changed={}", record.display());
    let label = if app == "web" { "Console" } else { "Portal" };
    let rebuild = "run `npm run browser:embedded` to rebuild the embedded Portal and Console";
    let Ok(text) = fs::read_to_string(&record) else {
        panic!(
            "{} is missing, so the embedded {label} cannot be checked against \
            its sources; {rebuild}",
            record.display()
        );
    };
    let mut lines = text.lines();
    let recorded = lines.next().unwrap_or_default();
    let mut pathspecs = Vec::new();
    let mut generated_paths = Vec::new();
    for line in lines.filter(|line| !line.is_empty()) {
        if let Some(generated_path) = line.strip_prefix("generated:") {
            generated_paths.push(generated_path);
        } else {
            pathspecs.push(line);
        }
    }
    let listed = if pathspecs.is_empty() {
        Vec::new()
    } else {
        let output = Command::new("git")
            .arg("-C")
            .arg(repository)
            .args([
                "ls-files",
                "-z",
                "--cached",
                "--others",
                "--exclude-standard",
                "--",
            ])
            .args(&pathspecs)
            .output();
        match output {
            Ok(output) if output.status.success() => output.stdout,
            // Outside a Git checkout there is nothing to compare with.
            _ => {
                println!(
                    "cargo:warning=cannot list the {label} sources with git; \
                    skipping the stale-asset check"
                );
                return;
            }
        }
    };
    let mut paths = listed
        .split(|byte| *byte == 0)
        .filter(|path| !path.is_empty())
        .map(|path| String::from_utf8(path.to_vec()).expect("UTF-8 source path"))
        .collect::<Vec<_>>();
    for generated_path in &generated_paths {
        let target = repository.join(generated_path);
        if target.is_dir() {
            let mut files = Vec::new();
            collect_files(&target, true, &mut files);
            for file in files {
                if let Ok(rel) = file.strip_prefix(repository) {
                    paths.push(rel.to_string_lossy().replace('\\', "/"));
                }
            }
        } else if target.is_file() {
            if let Ok(rel) = target.strip_prefix(repository) {
                paths.push(rel.to_string_lossy().replace('\\', "/"));
            }
        }
    }
    paths.sort();
    paths.dedup();
    let mut digest = Sha256::new();
    for path in &paths {
        let file = repository.join(path);
        // A tracked file deleted from the working tree is no longer an input.
        if !file.is_file() {
            continue;
        }
        let contents = fs::read(&file).expect("read embedded app source");
        digest.update(format!("{path}\0{}\n", hex(&Sha256::digest(&contents))));
    }
    let current = hex(&digest.finalize());
    assert!(
        current == recorded,
        "the embedded {label} in {} was built from other sources than the current \
        ones; {rebuild}",
        generated.display()
    );
    // Cargo reruns a failed build script regardless, so the sources are
    // declared only once they match, keeping the failure output short. Exclude
    // ignored non-input outputs (like npm/ and .svelte-kit/) so package builds
    // do not invalidate trellis-runtime, while explicitly watching generated
    // contract/WASM inputs.
    let mut ignored = BTreeSet::new();
    if !pathspecs.is_empty() {
        let output = Command::new("git")
            .arg("-C")
            .arg(repository)
            .args([
                "ls-files",
                "-z",
                "--others",
                "--ignored",
                "--exclude-standard",
                "--directory",
                "--",
            ])
            .args(&pathspecs)
            .output();
        if let Ok(output) = output {
            if output.status.success() {
                for raw in output.stdout.split(|byte| *byte == 0) {
                    if raw.is_empty() {
                        continue;
                    }
                    let path = String::from_utf8(raw.to_vec()).expect("UTF-8 ignored path");
                    ignored.insert(path.trim_end_matches('/').to_owned());
                }
            }
        }
    }
    for pathspec in &pathspecs {
        emit_rerun_excluding_ignored(repository, pathspec, &ignored);
    }
    for generated_path in &generated_paths {
        let target = repository.join(generated_path);
        if target.exists() {
            println!("cargo:rerun-if-changed={}", target.display());
        }
    }
}

fn main() {
    let manifest = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("manifest directory"));
    let generated = manifest.join("generated");
    // Release builds embed the assets the Pipeline built for the same commit,
    // and their build context has no Git checkout to compare with.
    if env::var("PROFILE").as_deref() != Ok("release") {
        let repository = manifest.join("../..");
        check_fresh(&repository, &generated, "portal");
        check_fresh(&repository, &generated, "web");
    }
    let portal = generated.join("portal");
    println!("cargo:rerun-if-changed={}", portal.display());
    let mut portal_files = Vec::new();
    if portal.is_dir() {
        collect_files(&portal, false, &mut portal_files);
    }
    assert!(
        !portal_files.is_empty(),
        "embedded portal assets are missing at {}; run `cargo xtask build` to \
        prepare them instead of invoking cargo directly",
        portal.display()
    );
    generate_index(&generated.join("web"), "web_assets.rs");
}
