import json
from pathlib import Path

import pytest


@pytest.fixture(scope="session", autouse=True)
def create_test_config():
    """
    Create a test config.json for DAG tests.
    Mirrors digital-land's test fixture pattern.
    """
    config_path = Path("dags/config.json")

    test_config = {
        "env": "development",
        "schedule": None,
    }

    backup_path = None
    if config_path.exists():
        backup_path = config_path.with_suffix(".json.backup")
        config_path.rename(backup_path)

    with open(config_path, "w") as f:
        json.dump(test_config, f, indent=4)

    yield config_path

    if config_path.exists():
        config_path.unlink()

    if backup_path and backup_path.exists():
        backup_path.rename(config_path)
