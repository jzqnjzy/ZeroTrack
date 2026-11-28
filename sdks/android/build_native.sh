#!/usr/bin/env bash
set -euo pipefail

# Build Android .so with 16 KiB ELF page alignment (Android 15+ requirement) and generate UniFFI Kotlin bindings.
ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
NDK_DIR="${ANDROID_NDK_HOME:-$(ls -d "$HOME"/Library/Android/sdk/ndk/27.* "$HOME"/Library/Android/sdk/ndk/28.* "$HOME"/Library/Android/sdk/ndk/26.* 2>/dev/null | tail -n 1)}"
export ANDROID_NDK_HOME="$NDK_DIR"
export RUSTFLAGS="-C link-arg=-Wl,-z,max-page-size=16384"

echo "Using ANDROID_NDK_HOME=$ANDROID_NDK_HOME"
cd "$ROOT_DIR"

cargo ndk -t arm64-v8a -t armeabi-v7a \
  -o sdks/android/src/main/jniLibs \
  build -p zerotrack-uniffi --release

RUSTFLAGS="" cargo run -p zerotrack-uniffi --bin uniffi-bindgen -- generate \
  --library sdks/android/src/main/jniLibs/arm64-v8a/libzerotrack_uniffi.so \
  --language kotlin \
  --out-dir sdks/android/src/main/kotlin

ls -lh sdks/android/src/main/jniLibs/arm64-v8a/libzerotrack_uniffi.so
