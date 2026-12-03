#!/usr/bin/env python3
"""Ensure every grouped Rust integration test is registered with Cargo."""

import sys
import tomllib
from pathlib import Path

root = Path(__file__).resolve().parents[1]
with (root / "Cargo.toml").open("rb") as file:
    manifest = tomllib.load(file)
registered = {item["path"] for item in manifest.get("test", [])}
present = {p.relative_to(root).as_posix() for p in (root / "tests/integration").rglob("*.rs")}
missing = sorted(present - registered)
stale = sorted(path for path in registered if not (root / path).is_file())
if missing or stale:
    for path in missing:
        print(f"Integration test is not registered in Cargo.toml: {path}", file=sys.stderr)
    for path in stale:
        print(f"Registered integration test does not exist: {path}", file=sys.stderr)
    raise SystemExit(1)
print(f"All {len(present)} integration tests are registered.")
