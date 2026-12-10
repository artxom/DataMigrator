.PHONY: fmt lint test smoke sandbox-up sandbox-down sandbox-e2e build-release

fmt:
	cargo fmt --all -- --check

lint:
	cargo clippy --workspace --all-targets -- -D warnings

test:
	cargo test --workspace

smoke:
	cargo test --workspace --test smoke_e2e -- --nocapture

sandbox-up:
	./sandbox/up.sh

sandbox-down:
	./sandbox/down.sh

sandbox-e2e:
	./sandbox/run_e2e_sandbox.sh

build-release:
	cargo build --release --bin migrator-app
