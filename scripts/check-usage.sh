#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export CARGO_TARGET_DIR="$PWD/target"

# Read the actual fenced block, failing if it was removed or became ambiguous.
block() {
    awk -v lang="$1" -v marker="$2" '
        $0 == "```" lang { inside = 1; body = ""; next }
        inside && $0 == "```" {
            if (index(body, marker)) { printf "%s", body; matches++ }
            inside = 0; next
        }
        inside { body = body $0 "\n" }
        END {
            if (matches != 1) {
                printf "%s: expected one %s block containing \"%s\", found %d\n", \
                    FILENAME, lang, marker, matches > "/dev/stderr"
                exit 1
            }
        }
    ' "$guide"
}

for guide in docs/usage.md docs/usage.zh-CN.md; do
    dir="target/usage/$(basename "$guide" .md)"
    mkdir -p "$dir/src/bin"
    {
        printf '%s\n' '[package]' 'name = "guide"' 'version = "0.0.0"' 'edition = "2024"' '[workspace]'
        # The tracing example also declares Worker, but not the Redis Scheduler.
        block toml 'halo_harbor_contrib ='
        # Keep the consumer dependency list isolated from the workspace's dev-dependencies.
        printf '%s\n' '[patch.crates-io]' \
            'halo-harbor = { path = "../../.." }' \
            'halo-harbor-contrib = { path = "../../../contrib" }' \
            'halo-harbor-worker = { path = "../../../worker" }' \
            'halo-harbor-macros = { path = "../../../macros" }'
    } > "$dir/Cargo.toml"
    cp Cargo.lock "$dir/Cargo.lock"
    block rust 'use worker::{Config, Engine}' > "$dir/src/bin/worker.rs"
    block rust 'impl Scheduler for Queue' > "$dir/src/bin/scheduler.rs"
    if [[ "$guide" == docs/usage.zh-CN.md ]]; then
        block rust 'struct ExampleSpider;' > "$dir/src/bin/basic.rs"
        block rust 'struct ArticleSpider;' > "$dir/src/bin/rules.rs"
    fi
    # The standalone guide may need crates that the workspace feature checks never fetched.
    cargo check --manifest-path "$dir/Cargo.toml" --bins
    # Check the public run().await call with both Redis and wrapped Memory schedulers.
    cargo clippy --frozen --manifest-path "$dir/Cargo.toml" --no-deps --bin worker --bin scheduler \
        -- -D clippy::large_futures
done
