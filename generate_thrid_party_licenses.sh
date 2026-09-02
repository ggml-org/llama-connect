#!/usr/bin/env bash
#
# Regenerates THIRD_PARTY_LICENSES.txt from the crate dependency graph.
#
# Run this after adding, removing or upgrading a dependency, and commit the
# resulting THIRD_PARTY_LICENSES.txt alongside the Cargo.lock change.
set -euo pipefail

cd "$(dirname "$0")"

if ! cargo about --version >/dev/null 2>&1; then
    echo "cargo-about is not installed. Install it with:" >&2
    echo "    cargo install cargo-about --locked --features cli" >&2
    exit 1
fi

# --fail turns an unlicensed or unaccepted crate into an error rather than a
# silent omission from the notices.
cargo about generate --fail -c about.toml -o THIRD_PARTY_LICENSES.txt about.hbs

echo "Wrote THIRD_PARTY_LICENSES.txt"
