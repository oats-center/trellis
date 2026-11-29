//! Whether a move from the previous release runs. An export imports into its
//! own release and, from the first stable release on, into every later one;
//! a release candidate imports only its own exports. A move from a previous
//! release that is a release candidate cannot pass, so it does not run, and
//! says so in the job's output.
use std::io::Write as _;

/// Whether `previous`, the release a move test's exporting installation
/// runs, is a stable release this build imports from. When it is not, this
/// says why the move `test` does not run, on the terminal itself, past the
/// test harness's capture, so the job's output shows it.
#[allow(dead_code, reason = "the upgrade test uses runs_from alone")]
pub fn moves_from(previous: &str, test: &str) -> bool {
    runs_from(
        previous,
        test,
        "release candidates import only their own exports; this move runs once the \
        previous release is a stable release",
    )
}

/// Whether a test against the previous release `previous` runs: only when it
/// is a stable release, as release candidates promise each other nothing and
/// this build's client need not even sign in to one. When it is not, this
/// says why `test` does not run, giving `reason`, on the terminal itself.
pub fn runs_from(previous: &str, test: &str, reason: &str) -> bool {
    let version = semver::Version::parse(previous).expect("a release version");
    if version.pre.is_empty() {
        return true;
    }
    let _ = writeln!(
        std::io::stderr(),
        "{test}: not run: the previous release, Trellis {previous}, is a release candidate, \
        and {reason}"
    );
    false
}
