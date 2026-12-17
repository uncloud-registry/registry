#!/usr/bin/env bash
# Local multi-node Bee + localchain testbed driver for uncloud-registry.
#
# Usage:
#   bash scripts/e2e/testbed.sh build-bee [--rebuild]
#   bash scripts/e2e/testbed.sh up [--build]
#   bash scripts/e2e/testbed.sh status
#   bash scripts/e2e/testbed.sh logs [service...]
#   bash scripts/e2e/testbed.sh down [-v]
#   bash scripts/e2e/testbed.sh fund <address> [eth=10] [bzz=100]
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
# shellcheck source=lib.sh
source "$SCRIPT_DIR/lib.sh"

cd "$REPO_ROOT"

TESTBED_DIR="$REPO_ROOT/.testbed"
SECRETS_DIR="$TESTBED_DIR/secrets"
E2E_ENV_FILE="$TESTBED_DIR/stack.env"
E2E_PROJECT="uncloud-registry-testbed"
COMPOSE_FILE="$REPO_ROOT/compose.testbed.yaml"

BEE_REPO="${BEE_REPO:-$HOME/dev/bee}"
BEE_REF="${BEE_REF:-origin/master}"
BEE_IMAGE="${BEE_IMAGE:-uncloud-registry/bee:testbed}"

# bee-localchain fixtures: public dev key and contract addresses (test-only).
CHAIN_RPC="http://127.0.0.1:8546"
CHAIN_DEV_PK="0x4663c222787e30c1994b59044aa5045377a6e79193a8ead88293926b535c722d"
CHAIN_DEV_ACCT="0x62cab2b3b55f341f10348720ca18063cdb779ad5"
CHAIN_BZZ="0x6AAB14FE9cccd64A502d23842d916eB5321c26E7"
CHAIN_POSTAGE="0x657241f4494A2F15Ba75346E691d753A978C72Df"

tb_compose() {
  docker compose -p "$E2E_PROJECT" -f "$COMPOSE_FILE" --env-file "$E2E_ENV_FILE" "$@"
}

build_bee() {
  local rebuild="${1:-false}"
  if [ "$rebuild" != "true" ] && docker image inspect "$BEE_IMAGE" >/dev/null 2>&1; then
    e2e_info "using existing Bee image $BEE_IMAGE (pass --rebuild to rebuild)"
    return 0
  fi
  [ -d "$BEE_REPO/.git" ] || { echo "error: BEE_REPO ($BEE_REPO) is not a git repo" >&2; exit 2; }
  local sha wt
  sha="$(git -C "$BEE_REPO" rev-parse "$BEE_REF")"
  wt="$(mktemp -d "${TMPDIR:-/tmp}/bee-testbed.XXXXXX")"
  trap 'git -C "$BEE_REPO" worktree remove -f "$wt" >/dev/null 2>&1 || rm -rf "$wt"' RETURN
  e2e_info "building $BEE_IMAGE from $BEE_REPO @ $sha"
  git -C "$BEE_REPO" worktree add -f --detach "$wt" "$sha" >/dev/null
  docker build --pull -t "$BEE_IMAGE" "$wt"
}

init_env() {
  mkdir -p "$TESTBED_DIR"
  if [ ! -d "$SECRETS_DIR" ]; then
    mkdir -p "$SECRETS_DIR"
    chmod 0700 "$SECRETS_DIR"
    e2e_write_master_key "$SECRETS_DIR"
    e2e_write_internal_secret "$SECRETS_DIR"
    e2e_write_internal_tls "$SECRETS_DIR"
    e2e_write_bee_password "$SECRETS_DIR"
  fi
  if [ ! -f "$E2E_ENV_FILE" ]; then
    local session_secret registry_seed
    session_secret="$(e2e_gen_session_secret)"
    registry_seed="$(e2e_gen_registry_seed)"
    e2e_write_jwks "$SECRETS_DIR" "$registry_seed" "cp-ed25519-1"
    cat >"$E2E_ENV_FILE" <<EOF
SECRETS_DIR=$SECRETS_DIR
BEE_IMAGE=$BEE_IMAGE
CONTROLPLANE_MODE=production
CONTROLPLANE_EXTERNAL_URL=https://controlplane.localhost
CONTROLPLANE_REGISTRY_DOMAIN=localhost
CONTROLPLANE_HOST=controlplane.localhost
REGISTRY_HOST_GLOB=*.localhost
CONTROLPLANE_TOKEN_SECRET=$session_secret
CONTROLPLANE_REGISTRY_ED25519_KEY=$registry_seed
CONTROLPLANE_REGISTRY_KEY_ID=cp-ed25519-1
REGISTRY_AUTH_REALM=https://controlplane.localhost/token
REGISTRY_PING_CHALLENGE=true
BEE_BOOTNODE=
EOF
    chmod 0600 "$E2E_ENV_FILE"
  fi
  # Controlplane resolution binds tokens to the resolved host; the registry
  # refuses to start with a static audience allowlist.
  if grep -q '^REGISTRY_TOKEN_AUDIENCE=' "$E2E_ENV_FILE"; then
    grep -v '^REGISTRY_TOKEN_AUDIENCE=' "$E2E_ENV_FILE" >"$E2E_ENV_FILE.tmp"
    chmod 0600 "$E2E_ENV_FILE.tmp"
    mv "$E2E_ENV_FILE.tmp" "$E2E_ENV_FILE"
  fi
}

discover_bootnode() {
  local waited=0 addr=""
  while [ "$waited" -lt 120 ]; do
    addr="$(curl -sS --max-time 2 http://127.0.0.1:1632/addresses 2>/dev/null | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
    for u in d.get("underlay", []):
        if "/p2p/" in u:
            pid = u.split("/p2p/")[-1]
            print(f"/dns4/bee-bootnode/tcp/1634/p2p/{pid}")
            break
except Exception:
    pass
' || true)"
    if [ -n "$addr" ]; then
      break
    fi
    sleep 2
    waited=$((waited + 2))
  done
  [ -n "$addr" ] || { echo "error: bee-bootnode did not expose underlay address" >&2; return 1; }
  python3 - "$E2E_ENV_FILE" "$addr" <<'PY'
import sys
p, val = sys.argv[1], sys.argv[2]
lines = [l for l in open(p).read().splitlines() if not l.startswith("BEE_BOOTNODE=")]
lines.append(f"BEE_BOOTNODE={val}")
open(p, "w").write("\n".join(lines) + "\n")
PY
  e2e_info "bootnode: $addr"
}

init_chain_economics() {
  local role="0x1337d7d57528a8879766fdf2d0456253114c66c4fc263c97168bfdb007c64c66"
  if ! command -v cast >/dev/null 2>&1; then
    e2e_info "warning: 'cast' not found; skipping localchain PostageStamp price setup"
    return 0
  fi
  local price
  price="$(cast call --rpc-url "$CHAIN_RPC" "$CHAIN_POSTAGE" 'lastPrice()(uint64)' 2>/dev/null | awk '{print $1}' || echo 0)"
  if [ "${price:-0}" = "0" ]; then
    e2e_info "configuring localchain PostageStamp price=24000 minValidity=12"
    cast send --rpc-url "$CHAIN_RPC" --private-key "$CHAIN_DEV_PK" "$CHAIN_POSTAGE" 'grantRole(bytes32,address)' "$role" "$CHAIN_DEV_ACCT" >/dev/null
    cast send --rpc-url "$CHAIN_RPC" --private-key "$CHAIN_DEV_PK" "$CHAIN_POSTAGE" 'setPrice(uint256)' 24000 >/dev/null
    cast send --rpc-url "$CHAIN_RPC" --private-key "$CHAIN_DEV_PK" "$CHAIN_POSTAGE" 'setMinimumValidityBlocks(uint64)' 12 >/dev/null
  fi
}

# fund_account sends ETH and BZZ (TST, 16 decimals) from the dev account.
fund_account() {
  local to="$1" eth="${2:-10}" bzz="${3:-100}"
  [[ "$to" =~ ^0x[0-9a-fA-F]{40}$ ]] || { echo "error: address must be 0x + 40 hex chars" >&2; exit 2; }
  e2e_require cast
  cast send --rpc-url "$CHAIN_RPC" --private-key "$CHAIN_DEV_PK" "$to" --value "${eth}ether" >/dev/null
  cast send --rpc-url "$CHAIN_RPC" --private-key "$CHAIN_DEV_PK" "$CHAIN_BZZ" 'transfer(address,uint256)' "$to" "$(cast parse-units "$bzz" 16)" >/dev/null
  echo "funded $to"
  echo "  ETH: $(cast balance --rpc-url "$CHAIN_RPC" -e "$to")"
  echo "  BZZ: $(cast call --rpc-url "$CHAIN_RPC" "$CHAIN_BZZ" 'balanceOf(address)(uint256)' "$to" | awk '{print $1}') base units (16 decimals)"
}

mesh_bees() {
  e2e_info "meshing Bee nodes"
  local ports=("1632:bee-bootnode" "1633:bee-1" "1643:bee-2" "1653:bee-3")
  local pids=()
  for entry in "${ports[@]}"; do
    local port="${entry%%:*}" host="${entry##*:}"
    local pid="" waited=0
    while [ "$waited" -lt 60 ]; do
      pid="$(curl -sS --max-time 2 "http://127.0.0.1:$port/addresses" 2>/dev/null | python3 -c '
import json, sys
try:
    for u in json.load(sys.stdin).get("underlay", []):
        if "/p2p/" in u:
            print(u.split("/p2p/")[-1])
            break
except Exception:
    pass
' || true)"
      [ -n "$pid" ] && break
      sleep 2
      waited=$((waited + 2))
    done
    [ -n "$pid" ] && pids+=("$port:$host:$pid")
  done
  for src in "${pids[@]}"; do
    local sport="${src%%:*}"
    for dst in "${pids[@]}"; do
      [ "$src" = "$dst" ] && continue
      local rest="${dst#*:}"
      local dhost="${rest%%:*}" dpid="${rest##*:}"
      curl -sS -X POST "http://127.0.0.1:$sport/connect/dns4/$dhost/tcp/1634/p2p/$dpid" >/dev/null 2>&1 || true
    done
  done
}

cmd="${1:-}"
shift || true

case "$cmd" in
  build-bee)
    rebuild=false
    [ "${1:-}" = "--rebuild" ] && rebuild=true
    build_bee "$rebuild"
    ;;
  up)
    build_flag=""
    [ "${1:-}" = "--build" ] && build_flag="--build"
    e2e_require docker
    e2e_require curl
    e2e_require openssl
    e2e_require go
    e2e_require python3
    build_bee false
    init_env
    e2e_info "starting localchain + bee-bootnode"
    tb_compose up -d localchain localchain-proxy bee-bootnode
    init_chain_economics
    discover_bootnode
    e2e_info "starting bee-1, bee-2, bee-3"
    tb_compose up -d bee-1 bee-2 bee-3
    mesh_bees
    e2e_info "starting controlplane, registry, caddy"
    tb_compose up -d $build_flag controlplane registry caddy
    e2e_info "testbed is up:"
    echo "  Dashboard / Control Plane: https://controlplane.localhost (or http://127.0.0.1:8081)"
    echo "  Registry wildcard:         https://<slug>.localhost"
    echo "  Bee gateways:              http://127.0.0.1:1633, :1643, :1653 (bootnode :1632)"
    echo "  Localchain JSON-RPC:       http://127.0.0.1:8546 (chainId 12345)"
    echo "  Pre-funded dev key:        0x62cab2b3b55f341f10348720ca18063cdb779ad5"
    ;;
  status)
    tb_compose ps
    for port in 1632 1633 1643 1653; do
      peers="$(curl -sS --max-time 2 "http://127.0.0.1:$port/peers" 2>/dev/null | python3 -c 'import json,sys; print(len(json.load(sys.stdin).get("peers", [])))' 2>/dev/null || echo "down")"
      echo "bee :$port peers=$peers"
    done
    echo "controlplane readyz: $(curl -sS -o /dev/null -w '%{http_code}' http://127.0.0.1:8081/readyz || echo 000)"
    ;;
  logs)
    tb_compose logs -f "$@"
    ;;
  down)
    if [ "${1:-}" = "-v" ]; then
      [ -f "$E2E_ENV_FILE" ] && tb_compose down -v --remove-orphans || true
      rm -rf "$TESTBED_DIR"
    else
      [ -f "$E2E_ENV_FILE" ] && tb_compose down --remove-orphans || true
    fi
    ;;
  fund)
    [ $# -ge 1 ] || { echo "usage: $0 fund <address> [eth=10] [bzz=100]" >&2; exit 2; }
    fund_account "$@"
    ;;
  *)
    echo "usage: $0 {build-bee [--rebuild]|up [--build]|status|logs [service...]|down [-v]|fund <address> [eth] [bzz]}" >&2
    exit 2
    ;;
esac
