#!/usr/bin/env bash
# Checks the dependency tree of the workspace:
#   1. the network-free crates (taskfab-api, taskfab-core, taskfab-mirror, taskfab-console)
#      pull no networking crate, whatever their features;
#   2. a single crypto provider is linked: no `ring`, `openssl-sys` or `native-tls`, on any
#      target, in normal, build and dev dependencies.
# Run from anywhere: scripts/check-dependency-tree.sh
set -euo pipefail

cd "$(dirname "$0")/.."

network_free=(taskfab-api taskfab-core taskfab-mirror taskfab-console)
networking='^(tonic|hyper|rustls|tokio-rustls|reqwest) '
banned=(ring openssl-sys native-tls)
failed=0

for crate in "${network_free[@]}"; do
    found=$(cargo tree --package "$crate" --all-features --target all --edges normal,build \
        --prefix none 2>/dev/null | grep -E "$networking" | sort -u || true)
    if [[ -n "$found" ]]; then
        echo "error: $crate depends on networking crates:"
        echo "$found" | sed 's/^/  /'
        failed=1
    else
        echo "ok: $crate has no networking dependency"
    fi
done

for crate in "${banned[@]}"; do
    # `cargo tree --invert` prints nothing, or fails, when the crate is not in the tree.
    found=$(cargo tree --workspace --all-features --target all --edges normal,build,dev \
        --invert "$crate" 2>/dev/null || true)
    if [[ -n "$found" ]]; then
        echo "error: $crate is in the dependency tree:"
        echo "$found" | sed 's/^/  /'
        failed=1
    else
        echo "ok: $crate is not in the dependency tree"
    fi
done

exit "$failed"
