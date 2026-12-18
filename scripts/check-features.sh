#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

# Check each consumer separately: workspace feature unification can hide missing gates.
check() {
    local package="$1" features="$2" expected="$3" drivers
    local args=(--locked -p "$package" --no-default-features)
    if [[ -n "$features" ]]; then
        args+=(--features "$features")
    fi
    cargo check "${args[@]}" --all-targets
    drivers=$(cargo tree "${args[@]}" --edges normal,build --prefix none |
        awk '$1 ~ /^(async-openai|thirtyfour|redis|sqlx|sqlx-mysql|sqlx-postgres)$/ { print $1 }' |
        LC_ALL=C sort -u | paste -sd, -)
    if [[ "$drivers" != "$expected" ]]; then
        echo "$package [$features]: expected '$expected', found '$drivers'" >&2
        exit 1
    fi
}

check halo-harbor "" ""
check halo-harbor-worker "" ""
check halo-harbor-worker browser thirtyfour
check halo-harbor-worker ai async-openai
check halo-harbor-contrib "" ""
check halo-harbor-contrib redis redis
check halo-harbor-contrib redis,browser redis,thirtyfour
check halo-harbor-contrib mysql sqlx,sqlx-mysql
check halo-harbor-contrib postgres sqlx,sqlx-postgres
