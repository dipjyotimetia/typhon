#!/usr/bin/env bash
# sdk/scripts/e2e.sh: checks the TypeScript and Python SDKs against the real
# Go engine. For each SDK it starts the echo adapter example on a Unix
# socket, certifies it with both conformance kits
# (conformance/adapter/host TestExternalEchoAdapter), runs a short scenario
# through it with `typhon run`, and checks the run passed with every
# operation answered OK.
#
# Needs Go, Node.js with sdk/typescript installed (npm ci) and uv with
# sdk/python synced (uv sync); the script builds the TypeScript SDK itself. Run from anywhere:
#   bash sdk/scripts/e2e.sh [typescript|python]...
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  rm -rf "$work"
}
trap cleanup EXIT

sdks=("$@")
[ ${#sdks[@]} -gt 0 ] || sdks=(typescript python)

echo "==> build typhon"
(cd "$root" && go build -o "$work/typhon" ./cmd/typhon)

(cd "$root/sdk/typescript" && npm run build && npx tsc -p tsconfig.examples.json)

for sdk in "${sdks[@]}"; do
  socket="$work/$sdk.sock"
  case "$sdk" in
    typescript) (cd "$root/sdk/typescript" && exec node dist-examples/echo-adapter.js -socket "$socket") >"$work/$sdk.log" 2>&1 & ;;
    python) (cd "$root/sdk/python" && exec uv run --frozen python examples/echo_adapter.py -socket "$socket") >"$work/$sdk.log" 2>&1 & ;;
    *) echo "unknown SDK $sdk" >&2; exit 2 ;;
  esac
  pids+=($!)
  for _ in $(seq 1 100); do [ -S "$socket" ] && break; sleep 0.1; done
  [ -S "$socket" ] || { echo "$sdk adapter did not listen:"; cat "$work/$sdk.log"; exit 1; }

  echo "==> $sdk: conformance"
  (cd "$root" && TYPHON_CONFORMANCE_SOCKET="$socket" go test -count=1 -run TestExternalEchoAdapter ./conformance/adapter/host/)

  echo "==> $sdk: typhon run"
  cat >"$work/$sdk.yaml" <<YAML
name: sdk-$sdk-e2e
seed: 1
hardEnd: 4s
adapters:
  echo:
    sidecar: {socket: $socket}
    kinds: [echo]
scenarios:
  - name: echo
    workload: constant:50/s
    slots: 1
    steps:
      - name: say
        op: echo
        kind: echo
        payload: {msg: hi}
      - end: true
thresholds:
  - {step: echo/say, error_rate: "<=0%"}
YAML
  "$work/typhon" run "$work/$sdk.yaml" --lab --out "$work/ev-$sdk" >"$work/$sdk-run.txt" 2>&1 || {
    echo "$sdk: typhon run failed:"; cat "$work/$sdk-run.txt"; exit 1; }
  grep -E "requests \.|errors \." "$work/$sdk-run.txt" | head -2
  # 50/s for 4s: about 200 operations must have run, every one OK.
  n=$(awk '/requests \.+/ {print $3; exit}' "$work/$sdk-run.txt")
  [ "${n:-0}" -ge 150 ] || { echo "$sdk: only ${n:-0} requests ran"; cat "$work/$sdk-run.txt"; exit 1; }
done
echo "sdk e2e: all passed"
