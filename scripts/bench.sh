#!/usr/bin/env bash
# Run from a clean checkout. No Homebrew installation, daemon registration or system changes.
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_INCREMENTAL=0
b=crates/fluxrtc-bench
ref=benchmarks/competitors/webrtc-rs-sfu
cache=/tmp/fluxrtc-bench-cache
out="results/$(date -u +%Y%m%d-%H%M%S)-$$"
suite=A,B,C,D
stacks=fluxrtc,naive,webrtc-rs,livekit
mode=run
publication=0
args=()
while (($#)); do
  case $1 in
    --render|--verify|--profile-alloc) mode=${1#--} ;;
    --out) out=$2; shift ;;
    --suite) suite=$2; shift ;;
    --stacks) stacks=$2; shift ;;
    --seconds|--workers|--fanout|--seed|--repeat) args+=("$1" "$2"); shift ;;
    --require-clean) publication=1 ;;
    --smoke) args+=("$1");;
    --help|-h) echo 'bench.sh [--require-clean] [--smoke|--profile-alloc|--render|--verify] [--out DIR] [--suite A,B,C,D] [--workers 1,6,18] [--fanout 1,8,32,128] [--stacks fluxrtc,naive,webrtc-rs,livekit] [--seed 42] [--repeat 5] [--seconds 60]'; exit ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
  shift
done
export FLUXRTC_REQUIRE_CLEAN=$publication
if [[ $mode == render || $mode == verify ]]; then
  exec python3 "$b/tables.py" "$mode" "$out"
fi
export FLUXRTC_START_COMMIT
FLUXRTC_START_COMMIT=$(git rev-parse HEAD)
if ((publication)); then
  [[ -z $(git status --porcelain) ]] || { echo "Publication requires a clean Git checkout" >&2; exit 1; }
  python3 "$b/tables.py" preflight "$out" "${args[@]}" --require-clean
fi
if [[ -e $out/runs.jsonl ]]; then echo "Choose a fresh --out directory, $out already contains runs" >&2; exit 1; fi
mkdir -p "$out"
echo "Artifacts: $out"
# An incomplete run keeps its completed rows and exit status. Never render
# or verify a partial matrix as a successful result.
record_failure() {
  local rc=$?
  printf '{"exit_status":%d,"stage":"%s"}\n' "$rc" "$stage" >"$out/failure.json"
  exit "$rc"
}
stage=build
trap record_failure ERR
cargo +1.98.0 build -p fluxrtc-bench --release --locked --bins
args+=(--suite "$suite" --stacks "$stacks" --out "$out")
if [[ $mode == run ]]; then
  if [[ $stacks == *fluxrtc* && $suite == *C* ]]; then cargo +1.98.0 build --locked --release -p fluxrtc-server --bin fluxrtcd; fi
  if [[ $stacks == *webrtc-rs* && $suite =~ [BC] ]]; then
    cargo +1.98.0 build --release --locked --manifest-path "$ref/Cargo.toml"
  fi
  if [[ $stacks == *livekit* && $suite =~ [ABC] ]]; then
    [[ $(uname -sm) == "Darwin arm64" ]] || { echo 'LiveKit bottle requires native macOS arm64. Pass --stacks fluxrtc,naive,webrtc-rs to omit.' >&2; exit 1; }
    lk=$cache/livekit-1.14.1
    sha=38a7ee14bf3c71628e4f214be87f72a41f96d3a7aec01e7857cab388c24c4399
    mkdir -p "$lk"
    if [[ ! -f $lk/bottle.gz ]]; then
      curl --fail --silent --show-error -L --retry 3 -H 'Authorization: Bearer QQ==' \
        "https://ghcr.io/v2/homebrew/core/livekit/blobs/sha256:$sha" -o "$lk/bottle.part"
      mv "$lk/bottle.part" "$lk/bottle.gz"
    fi
    (cd "$lk"; echo "$sha  bottle.gz" | shasum -a 256 -c -; tar -xzf bottle.gz livekit/1.14.1/bin/livekit-server)
    bin=$lk/livekit/1.14.1/bin/livekit-server
    file "$bin" | grep 'Mach-O 64-bit executable arm64'
    "$bin" --version | grep -F 'version 1.14.1'
    if [[ ! -x $cache/py/bin/python ]]; then python3 -m venv "$cache/py"; fi
    "$cache/py/bin/python" -m pip --disable-pip-version-check install --quiet --only-binary=:all: \
       livekit==1.0.20 numpy==2.0.2 protobuf==6.33.6 aiofiles==25.1.0 types-protobuf==6.32.1.20251210
  fi
  stage=measurement
  target/release/fluxrtc-bench "${args[@]}"
else
  args=(--profile-alloc)
fi
stage=allocation
target/release/alloc_probe >>"$out/runs.jsonl"
stage=report
if ((publication)); then args+=(--require-clean); fi
python3 "$b/tables.py" record "$out" "${args[@]}"
python3 "$b/tables.py" verify "$out"
