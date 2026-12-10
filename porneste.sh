#!/usr/bin/env bash
# Porneste panoul de control PAD (Linux / macOS). Browserul se deschide singur.
set -e
cd "$(dirname "$0")/interfata_rust"
command -v cargo >/dev/null || { echo "Rust nu este instalat: https://rustup.rs"; exit 1; }
command -v go >/dev/null || { echo "Go nu este instalat: https://go.dev/dl/"; exit 1; }
echo "Pornesc panoul de control PAD -> http://localhost:8080/"
exec cargo run --release
