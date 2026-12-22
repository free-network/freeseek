#!/bin/sh
# Builds the APK: the Rust UI (libfreeseek.so) for both ABIs with cargo-ndk, then Gradle.
# In the Nix dev shell: `nix develop .#android -c ./android/build.sh`.
set -eu
cd "$(dirname "$0")"
cargo ndk -t arm64-v8a -t x86_64 -P 29 -o app/src/main/jniLibs build --release -p freeseek --lib
./gradlew --no-daemon assembleDebug
echo "app/build/outputs/apk/debug/app-debug.apk"
