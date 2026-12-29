set shell := ["bash", "-eu", "-o", "pipefail", "-c"]

default: ci

fmt:
    cargo fmt --all

fmt-check:
    cargo fmt --all -- --check

lint:
    cargo clippy --all-targets --all-features -- -D warnings

test:
    cargo test --all-features
    cargo test --doc

docs:
    RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features

ci: fmt-check lint test docs
