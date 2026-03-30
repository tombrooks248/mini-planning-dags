import csv
import json
import os
import tempfile
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path

# Default args for all DAGs — mirrors digital-land pattern
dag_default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "dagrun_timeout": timedelta(minutes=5),
}


def get_config(path=None):
    """Load config from config.json in the dags directory."""
    if path is None:
        my_dir = os.path.dirname(os.path.abspath(__file__))
        path = os.path.join(my_dir, "config.json")
    with open(path) as file:
        config = json.load(file)
    return config


def load_specification_datasets():
    """
    Fetch the dataset specification CSV from GitHub.
    Returns a dict keyed by dataset name.

    This mirrors digital-land's pattern of fetching specification at DAG parse time.
    Replace the URL below with your own GitHub repo's raw URL once pushed.
    """
    # TODO: Replace with your own GitHub username/org
    dataset_spec_url = os.environ.get(
        "SPECIFICATION_URL",
        "https://raw.githubusercontent.com/YOUR_GITHUB_USERNAME/mini-planning-specification/main/specification/dataset.csv",
    )

    with tempfile.TemporaryDirectory() as tmpdir:
        dataset_spec_path = Path(tmpdir) / "dataset.csv"
        urllib.request.urlretrieve(dataset_spec_url, dataset_spec_path)

        datasets_dict = {}
        with open(dataset_spec_path, newline="") as f:
            dictreader = csv.DictReader(f)
            for row in dictreader:
                datasets_dict[row["dataset"]] = row

        return datasets_dict


def get_collections_dict(datasets):
    """
    Given a list of datasets, return a dictionary where the keys are the collection names
    and the values are lists of dataset names in that collection.
    """
    collections_dict = {}
    for dataset in datasets:
        collection = dataset.get("collection", None)
        dataset_name = dataset.get("dataset", None)
        if collection and dataset_name:
            if collection in collections_dict:
                collections_dict[collection].append(dataset_name)
            else:
                collections_dict[collection] = [dataset_name]
    return collections_dict


def push_vpc_config(ti, conf):
    """Push VPC configuration to XCom for ECS tasks."""
    aws_vpc_config = {
        "subnets": conf.get(section="custom", key="ecs_task_subnets").split(","),
        "securityGroups": conf.get(section="custom", key="ecs_task_security_groups").split(","),
        "assignPublicIp": "ENABLED",
    }
    ti.xcom_push(key="aws_vpc_config", value=aws_vpc_config)
