[private]
default:
    @just --list

# Run all tests, including the examples in the documentation
test:
    cargo test --release --all-targets
    cargo test --release --doc

# Check every interleaving of the sleep protocol
test-loom:
    RUSTFLAGS="--cfg loom" cargo test --release --lib signal --target-dir target/loom

# Run an example: quickstart, live_edit or udp_source
example name="quickstart" *args:
    cargo run --release --example {{ name }} -- {{ args }}

# Run FFTs on the GPU (the first build takes a few minutes)
example-gpu:
    cargo run --release -p gpu-fft

# Measure what the library costs. Takes about 40 s; a filter selects lines.
bench *args:
    cargo bench --bench benchmark -- {{ args }}

# Format the code
fmt:
    cargo fmt --all

# Check formatting, lints and documentation
lint:
    cargo fmt --all --check
    cargo clippy --workspace --all-targets -- -D warnings
    RUSTDOCFLAGS="-D warnings" cargo doc --no-deps

# What CI runs on Linux
ci: lint test test-loom
