#!/usr/bin/env bash
# Build ZeroTrack Native Desktop/C SDK dynamic libraries + header.
# Usage:
#   bash sdks/native/build_native.sh [host|linux-x86_64|all]
set -euo pipefail

MODE="${1:-host}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"
OUT_ROOT="$REPO_ROOT/sdks/native/dist"
mkdir -p "$OUT_ROOT/include"
cp "$REPO_ROOT/sdks/native/include/zerotrack_sdk.h" "$OUT_ROOT/include/"

build_host() {
    echo "== Building ZeroTrack native SDK (host) =="
    RUSTC_WRAPPER="" cargo build -p zerotrack-sdk-native --release
    local os_dir="host"
    local ext="so"
    case "$(uname -s)" in
        Darwin) os_dir="macos-$(uname -m)"; ext="dylib" ;;
        Linux)  os_dir="linux-$(uname -m)"; ext="so" ;;
        MINGW*|MSYS*|CYGWIN*) os_dir="windows-$(uname -m)"; ext="dll" ;;
    esac
    mkdir -p "$OUT_ROOT/$os_dir"
    if [[ "$ext" == "dll" ]]; then
        cp "target/release/zerotrack_sdk.dll" "$OUT_ROOT/$os_dir/"
    else
        cp "target/release/libzerotrack_sdk.$ext" "$OUT_ROOT/$os_dir/"
    fi
    ls -lh "$OUT_ROOT/$os_dir"
}

build_linux_x86_64() {
    echo "== Cross-building ZeroTrack native SDK (x86_64-unknown-linux-gnu) =="
    local TARGET="x86_64-unknown-linux-gnu"
    local SYSROOT="${LINUX_SYSROOT:-/Volumes/data/toolchains/linux-sysroot}"
    [[ -d "$SYSROOT" ]] || { echo "Missing LINUX_SYSROOT: $SYSROOT"; exit 1; }
    export CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc
    export CXX_x86_64_unknown_linux_gnu=x86_64-linux-gnu-g++
    export AR_x86_64_unknown_linux_gnu=x86_64-linux-gnu-ar
    export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc
    export RUSTFLAGS="-L $SYSROOT/usr/lib/x86_64-linux-gnu -C link-arg=--sysroot=$SYSROOT -C link-arg=-B$SYSROOT/usr/lib/x86_64-linux-gnu"
    RUSTC_WRAPPER="" cargo build -p zerotrack-sdk-native --target "$TARGET" --release
    mkdir -p "$OUT_ROOT/linux-x86_64"
    cp "target/$TARGET/release/libzerotrack_sdk.so" "$OUT_ROOT/linux-x86_64/"
    ls -lh "$OUT_ROOT/linux-x86_64/libzerotrack_sdk.so"
}

case "$MODE" in
    host) build_host ;;
    linux-x86_64) build_linux_x86_64 ;;
    all) build_host; build_linux_x86_64 ;;
    *) echo "Unknown mode: $MODE (use host|linux-x86_64|all)"; exit 1 ;;
esac
