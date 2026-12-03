"""Structural repository checks (no Docker required)."""
from pathlib import Path
import json

ROOT = Path(__file__).resolve().parents[1]


def main():
    import yaml  # installed by the CI workflow

    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    expected = {"postgres", "redpanda", "connect", "rustfs", "bucket-init", "iceberg-rest", "spark"}
    actual = set(compose["services"])
    assert expected <= actual, f"missing services: {expected - actual}"
    connector = json.loads((ROOT / "infra/debezium/postgres-connector.json").read_text())
    assert connector["config"]["connector.class"] == "io.debezium.connector.postgresql.PostgresConnector"
    assert connector["config"]["transforms.unwrap.delete.tombstone.handling.mode"] == "rewrite"
    for name in ("README.md", "LICENSE", "SECURITY.md", "docs/VALIDATION.md"):
        assert (ROOT / name).is_file(), name
    print("Repository structural checks passed")


if __name__ == "__main__":
    main()
