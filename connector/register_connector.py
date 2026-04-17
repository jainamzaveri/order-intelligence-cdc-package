import json
import sys
from pathlib import Path

import requests

CONNECT_URL = "http://localhost:8083/connectors"
CONFIG_PATH = Path(__file__).with_name("connector.json")


def main() -> int:
    if not CONFIG_PATH.exists():
        print(f"Missing connector config: {CONFIG_PATH}")
        return 1

    payload = json.loads(CONFIG_PATH.read_text())

    try:
        existing = requests.get(CONNECT_URL, timeout=10)
        existing.raise_for_status()
    except requests.RequestException as exc:
        print(f"Could not reach Kafka Connect at {CONNECT_URL}: {exc}")
        return 1

    connectors = existing.json()
    name = payload["name"]

    if name in connectors:
        print(f"Connector '{name}' already exists. Updating it...")
        update_url = f"{CONNECT_URL}/{name}/config"
        response = requests.put(update_url, json=payload["config"], timeout=20)
    else:
        print(f"Creating connector '{name}'...")
        response = requests.post(CONNECT_URL, json=payload, timeout=20)

    try:
        response.raise_for_status()
    except requests.RequestException:
        print("Connector registration failed.")
        print(response.text)
        return 1

    print("Connector ready.")
    print(response.text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
