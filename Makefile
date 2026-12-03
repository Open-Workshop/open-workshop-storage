.PHONY: build check test fmt fmt-check lint run-distributor run-loader release

CARGO ?= cargo

build:
	$(CARGO) build

check:
	python3 scripts/check_test_targets.py
	$(CARGO) check --locked --all-targets

test:
	$(CARGO) test --locked --all-features

fmt:
	$(CARGO) fmt

fmt-check:
	python3 scripts/check_test_targets.py
	$(CARGO) fmt --all -- --check

lint:
	$(CARGO) clippy --locked --all-targets --all-features -- -D warnings

run-distributor:
	$(CARGO) run --bin distributor

run-loader:
	$(CARGO) run --bin loader

release:
	$(CARGO) build --release
