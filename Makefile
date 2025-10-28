fmt:
	cargo +nightly fmt -- --config-path rustfmt-nightly.toml

clippy:
	cargo clippy --all-targets --all-features -- -D warnings
