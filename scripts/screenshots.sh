#!/usr/bin/env bash
# Screenshots of every page, dark and light, with demo data: <out>/{dark,light}/<page>.png.
# Usage: scripts/screenshots.sh [out-dir] [width]. Linux; needs xvfb-run (in the dev shell).
set -euo pipefail
out=$(realpath -m "${1:-target/screenshots}")
width=${2:-1280}
cargo build -q -p freeseek --example screens
for theme in dark light; do
    mkdir -p "$out/$theme"
    n=$([ "$theme" = dark ] && echo 2 || echo 1)
    OUT="$out/$theme" THEME=$n W=$width SLINT_BACKEND=winit-software \
        xvfb-run -a -s "-screen 0 $((width + 100))x900x24" target/debug/examples/screens
done
echo "$out"
