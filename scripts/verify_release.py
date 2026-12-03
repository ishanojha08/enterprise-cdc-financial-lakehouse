#!/usr/bin/env python3
"""Verify SHA-256 of the exact public repository files from RELEASE_MANIFEST.json."""
from __future__ import annotations
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    manifest = json.loads((ROOT / "RELEASE_MANIFEST.json").read_text())
    expected = manifest["files"]
    for name, expected_hash in expected.items():
        path = ROOT / name
        if not path.is_file():
            raise SystemExit(f"Missing file: {name}")
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        if digest != expected_hash:
            raise SystemExit(f"SHA-256 mismatch: {name}")
    print(f"Verified {len(expected)} repository file SHA-256 hashes")


if __name__ == "__main__":
    main()
