#!/usr/bin/env bash
#
# Packs the published npm packages into dist/npm, records each tarball's
# integrity in dist/npm/packages.json (in publication order), and runs npm's
# publication dry-run on those exact tarballs. The Pipeline publishes these
# tarballs, checked against the recorded integrity, without packing again.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
# shellcheck source=lib/tmpdir.sh
source "$root/scripts/lib/tmpdir.sh"

test -s ts/packages/trellis/auth/protocol_wasm/client/trellis_protocol_wasm_bg.wasm
test -s ts/packages/trellis/auth/protocol_wasm/provider/trellis_protocol_wasm_bg.wasm

npm_tag=latest
if [[ "${RELEASE_TAG:-}" == *-* ]]; then
  npm_tag=rc
fi
dest=dist/npm
rm -rf "$dest"
mkdir -p "$dest"
# Dependencies first: a package publishes only after what it depends on.
for package in result trellis-verifier trellis trellis-svelte trellis-testkit; do
  npm pack --json --pack-destination "$dest" "ts/packages/$package/npm"
done | jq -s '[.[][] | {name, version, filename, integrity}]' > "$dest/packages.json"
# Live-registry npm publish dry-run only runs when preparing an unpublished
# release (or explicitly requested); PRs and post-release runs still pack and
# install the exact tarballs without tripping over already-published versions.
# Packages already present on npm (e.g. from a partial release rerun) are
# skipped here and verified by integrity in the publish job's resume check.
if [[ -n "${RELEASE_TAG:-}" || "${GITHUB_REF:-}" == refs/heads/release/v* || "${TRELLIS_PUBLISH_DRY_RUN:-}" == 1 ]]; then
  while IFS=$'\t' read -r name version tarball; do
    if npm view "${name}@${version}" version >/dev/null 2>&1; then
      echo "Skipping npm publish --dry-run for already-published ${name}@${version}"
      continue
    fi
    npm publish --dry-run --access public --tag "$npm_tag" "./$dest/$tarball"
  done < <(jq -r '.[] | [.name, .version, .filename] | @tsv' "$dest/packages.json")
fi
