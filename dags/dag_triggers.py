"""
Master DAG that triggers all collection DAGs.
Mirrors digital-land's dag_triggers.py pattern.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule
from utils import get_collections_dict, get_config, load_specification_datasets

config = get_config()
dag_schedule = config.get("schedule", None)

datasets_dict = load_specification_datasets()
collections = get_collections_dict(datasets_dict.values())

with DAG(
    dag_id="trigger-all-collections",
    description="Master DAG that triggers all collection DAGs on a schedule",
    schedule=dag_schedule,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_tasks=4,
    is_paused_upon_creation=False,
):
    collection_tasks = []

    for collection in collections.keys():
        trigger = TriggerDagRunOperator(
            task_id=f"trigger-{collection}-collection",
            trigger_dag_id=f"{collection}-collection",
            wait_for_completion=True,
            trigger_rule=TriggerRule.ALL_DONE,
        )
        collection_tasks.append(trigger)
