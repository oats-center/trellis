use std::path::Path;
use std::process::Command;

use miette::{miette, IntoDiagnostic, Result, WrapErr};

pub(super) fn run_pretag_check(repo_root: &Path, tag: &str, git_ref: &str) -> Result<()> {
    println!("Checking {git_ref} for {tag} with the release profile.");
    // Only a release branch push publishes. Follow the run returned by gh so
    // a concurrent dispatch against the same ref cannot supply our verdict.
    let dispatch = Command::new("gh")
        .args([
            "workflow",
            "run",
            "release.yml",
            "--ref",
            git_ref,
            "-f",
            "runtime_profile=release",
        ])
        .current_dir(repo_root)
        .output()
        .into_diagnostic()
        .wrap_err("failed to start gh workflow run")?;
    if !dispatch.status.success() {
        return Err(miette!(
            "Pipeline dispatch failed: {}",
            String::from_utf8_lossy(&dispatch.stderr)
        ));
    }
    let stdout = String::from_utf8_lossy(&dispatch.stdout);
    let id = dispatched_run(&stdout)?;
    println!("Watching {}", stdout.trim());
    let status = Command::new("gh")
        .args(["run", "watch", id, "--exit-status"])
        .current_dir(repo_root)
        .status()
        .into_diagnostic()
        .wrap_err("failed to start gh run watch")?;
    if !status.success() {
        return Err(miette!("Pipeline run {id} did not pass"));
    }
    Ok(())
}

fn dispatched_run(output: &str) -> Result<&str> {
    output.trim().rsplit_once("/actions/runs/")
        .map(|(_, id)| id)
        .filter(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
        .ok_or_else(|| miette!("Pipeline dispatched but gh returned no run URL. Check the run in Actions before dispatching again."))
}

#[test]
fn follows_the_dispatched_run_without_guessing_when_gh_omits_the_url() {
    assert_eq!(
        dispatched_run("https://github.com/oats-center/trellis/actions/runs/49176639747\n")
            .unwrap(),
        "49176639747"
    );
    assert!(dispatched_run("").is_err());
    assert!(
        dispatched_run("https://github.com/oats-center/trellis/actions/runs/42/job/7").is_err()
    );
}
