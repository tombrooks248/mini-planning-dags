"""
Generate config.json for DAGs based on the target environment.
Mirrors digital-land's bin/generate_dag_config.py pattern.

Usage: python bin/generate_dag_config.py --env development
"""

import json
from pathlib import Path

import click


@click.command()
@click.option("--output-path", type=click.Path(), default=Path("dags/config.json"))
@click.option("--env", type=str, default="development")
def make_dag_config(output_path, env):
    configs = {
        "development": {
            "env": "development",
            "schedule": None,
        },
        "production": {
            "env": "production",
            "schedule": "0 0 * * *",
        },
    }

    config = configs.get(env, configs["development"])

    with open(output_path, "w") as f:
        json.dump(config, f, indent=4)

    print(f"Generated config for '{env}' at {output_path}")


if __name__ == "__main__":
    make_dag_config()
