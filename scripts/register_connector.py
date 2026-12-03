#!/usr/bin/env python3
"""Register or update the local Debezium connector without third-party deps."""
import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path

CONNECT_URL = os.environ.get("CONNECT_URL", "http://localhost:8083")
CONFIG_PATH = Path(__file__).resolve().parents[1] / "infra/debezium/postgres-connector.json"


def request(method, path, payload=None):
    raw = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        CONNECT_URL + path, data=raw, method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as response:
        return json.load(response)


def main():
    config = json.loads(CONFIG_PATH.read_text())
    config["config"]["database.user"] = os.environ.get("POSTGRES_USER", "demo")
    config["config"]["database.password"] = os.environ.get("POSTGRES_PASSWORD", "demo_password_change_me")
    config["config"]["database.dbname"] = os.environ.get("POSTGRES_DB", "commerce")
    for i in range(40):
        try:
            request("GET", "/connectors")
            break
        except (urllib.error.URLError, TimeoutError):
            if i == 39:
                raise RuntimeError("Kafka Connect not ready; inspect docker compose logs connect")
            time.sleep(3)
    try:
        result = request("POST", "/connectors", config)
        print("registered", result["name"])
    except urllib.error.HTTPError as exc:
        if exc.code != 409:
            raise
        request("PUT", "/connectors/postgres-commerce-cdc/config", config["config"])
        print("updated existing connector")
    status = request("GET", "/connectors/postgres-commerce-cdc/status")
    print(json.dumps(status, indent=2))
    if status.get("connector", {}).get("state") == "FAILED":
        raise SystemExit("connector FAILED; inspect the status trace")


if __name__ == "__main__":
    main()
