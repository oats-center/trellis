#!/usr/bin/env bash
# Run after staging the ordinary server, PostgreSQL and NATS. Only the new
# namespace has the public-class address and the port 443 listener.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
source "$root/scripts/lib/tmpdir.sh"
export TRELLIS_TEST_SERVER_BIN="${TRELLIS_TEST_SERVER_BIN:-$root/target/debug/trellis-server}"
export TRELLIS_TEST_CLI_BIN="${TRELLIS_TEST_CLI_BIN:-$root/target/debug/trellis}"
export TRELLIS_TEST_FIXTURE_BIN_DIR="${TRELLIS_TEST_FIXTURE_BIN_DIR:-$root/target/debug/fixtures}"
namespace=(unshare --user --map-current-user --keep-caps --net)
runner=()
if [[ "${GITHUB_ACTIONS:-}" == true ]]; then
  # Hosted Ubuntu blocks uid_map writes. Create only a network namespace,
  # then drop privileges before running any project code or PostgreSQL.
  namespace=(sudo -n unshare --net)
  runner=(setpriv --reuid="$(id -u)" --regid="$(id -g)" --init-groups --no-new-privs
    env "HOME=$HOME" "PATH=$PATH" "TMPDIR=$TMPDIR"
    "TRELLIS_TEST_SERVER_BIN=$TRELLIS_TEST_SERVER_BIN"
    "TRELLIS_TEST_CLI_BIN=$TRELLIS_TEST_CLI_BIN"
    "TRELLIS_TEST_FIXTURE_BIN_DIR=$TRELLIS_TEST_FIXTURE_BIN_DIR"
    "TRELLIS_TEST_NATS_BIN=$TRELLIS_TEST_NATS_BIN"
    "TRELLIS_TEST_POSTGRES_DIR=$TRELLIS_TEST_POSTGRES_DIR")
fi
"${namespace[@]}" bash -eu -c '
  ip link set lo up
  ip addr add 192.52.193.1/32 dev lo
  sysctl -qw net.ipv4.ip_unprivileged_port_start=0
  exec "$@"
' receiver "${runner[@]}" bash -eu -c '
  certs="$(mktemp -d "$TMPDIR/receiver.XXXXXXXX")"
  trap "rm -f \"$certs\"/{key,cert,ca,ca-key,csr,ca.srl}; rmdir \"$certs\"" EXIT
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 -subj /CN=ReceiverCA -keyout "$certs/ca-key" -out "$certs/ca"
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj /CN=Receiver -addext subjectAltName=IP:192.52.193.1 -keyout "$certs/key" -out "$certs/csr"
  openssl x509 -req -in "$certs/csr" -CA "$certs/ca" -CAkey "$certs/ca-key" -CAcreateserial -copy_extensions copy -days 1 -out "$certs/cert"
  SSL_CERT_FILE="$certs/ca" node --test ts/integration/_support/http_receiver.ts
'
