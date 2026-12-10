#!/usr/bin/env bash
#
# Downloads a pinned PostgreSQL distribution from theseus-rs/postgresql-binaries
# for this host, verifies its SHA-256 against
# crates/local-postgres/postgres-binaries.json, and installs the extracted tree
# (bin/, lib/, share/) into `--dest`.
set -euo pipefail

dest=""
version="${TRELLIS_TEST_POSTGRES_VERSION:-}"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --dest)
      dest="${2:-}"
      shift 2
      ;;
    --version)
      version="${2:-}"
      shift 2
      ;;
    *)
      echo "unknown argument: $1" >&2
      exit 2
      ;;
  esac
done
[[ -n "$dest" ]] || { echo "--dest is required" >&2; exit 2; }
pins="crates/local-postgres/postgres-binaries.json"
[[ -f "$pins" ]] || {
  echo "run from the repository root: $pins not found" >&2
  exit 1
}

if [[ -z "$version" ]]; then
  version="$(jq -r '.default_version' "$pins")"
fi

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) target="x86_64-unknown-linux-gnu" ;;
  Linux-aarch64 | Linux-arm64) target="aarch64-unknown-linux-gnu" ;;
  Darwin-x86_64) target="x86_64-apple-darwin" ;;
  Darwin-arm64 | Darwin-aarch64) target="aarch64-apple-darwin" ;;
  *)
    echo "unsupported host for pinned PostgreSQL: $(uname -s)/$(uname -m)" >&2
    exit 1
    ;;
esac

expected="$(jq -r --arg v "$version" --arg t "$target" '.versions[$v].sha256[$t] // empty' "$pins")"
[[ -n "$expected" ]] || {
  echo "no pinned sha256 for PostgreSQL $version ($target)" >&2
  exit 1
}

url="https://github.com/theseus-rs/postgresql-binaries/releases/download/${version}/postgresql-${version}-${target}.tar.gz"
mkdir -p "$dest"
dest="$(cd "$dest" && pwd)"

if [[ -x "$dest/bin/postgres" && -x "$dest/bin/initdb" && -f "$dest/.trellis-postgres-sha256" ]]; then
  installed_sha="$(cat "$dest/.trellis-postgres-sha256")"
  if [[ "$installed_sha" == "$expected" ]]; then
    echo "reusing PostgreSQL $version ($target) sha256=$expected"
    exit 0
  fi
fi

work="$(mktemp -d "${dest}/.pg-acquire.XXXXXX")"
trap 'rm -rf "$work"' EXIT

curl -fsSL --retry 10 --retry-all-errors --retry-delay 10 --retry-max-time 300 \
  --output "$work/postgresql.tar.gz" "$url"
actual="$(sha256sum "$work/postgresql.tar.gz" | cut -d ' ' -f 1)"
[[ "$actual" == "$expected" ]] || {
  echo "checksum mismatch for $url: expected $expected, got $actual" >&2
  exit 1
}

mkdir -p "$work/extract"
tar -xzf "$work/postgresql.tar.gz" -C "$work/extract"

# theseus-rs tarballs either contain bin/ directly or a single top-level directory.
src_root="$work/extract"
if [[ ! -x "$src_root/bin/postgres" ]]; then
  nested="$(find "$work/extract" -maxdepth 3 -type f -name postgres -path '*/bin/postgres' | head -n1)"
  [[ -n "$nested" ]] || {
    echo "bin/postgres not found in extracted archive $url" >&2
    exit 1
  }
  src_root="$(dirname "$(dirname "$nested")")"
fi

rm -rf "$dest/bin" "$dest/lib" "$dest/share" "$dest/include" "$dest/.trellis-postgres-sha256"
for sub in bin lib share include; do
  if [[ -d "$src_root/$sub" ]]; then
    cp -a "$src_root/$sub" "$dest/$sub"
  fi
done
printf '%s\n' "$actual" > "$dest/.trellis-postgres-sha256"
echo "acquired PostgreSQL $version ($target) sha256=$actual"
