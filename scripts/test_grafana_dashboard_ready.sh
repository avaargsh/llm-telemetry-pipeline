#!/usr/bin/env bash
set -Eeuo pipefail
source "${1:?helper path required}"
export GRAFANA_ADMIN_USER=fixture GRAFANA_ADMIN_PASSWORD=fixture
root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
sleep() { :; }
curl() {
  local output='' n status
  while (($#)); do
    case "$1" in
      -o|--output) output=$2; shift 2 ;;
      *) shift ;;
    esac
  done
  n=$(cat "$root/calls")
  n=$((n+1))
  echo "$n" > "$root/calls"
  case "$scenario" in
    eventual) if ((n == 1)); then status=404; else status=200; fi ;;
    missing) status=404 ;;
    unauthorized) status=401 ;;
    server_error) status=500 ;;
    transport) return 7 ;;
  esac
  printf '%s\n' "$status" > "$output"
  printf '%s' "$status"
}
check() {
  scenario=$1
  local want=$2 calls=$3 rc=0
  echo 0 > "$root/calls"
  fetch_provisioned_dashboard fixture-uid "$root/dashboard.json" 2> "$root/error" || rc=$?
  [[ "$rc" == "$want" && $(cat "$root/calls") == "$calls" ]] || {
    echo "FAIL $scenario: rc=$rc calls=$(cat "$root/calls")" >&2; exit 1;
  }
  if [[ "$want" == 0 ]]; then
    [[ $(cat "$root/dashboard.json") == 200 ]]
  fi
  echo "PASS $scenario"
}
check eventual 0 2
check missing 1 30
check unauthorized 1 1
check server_error 1 1
check transport 1 1
