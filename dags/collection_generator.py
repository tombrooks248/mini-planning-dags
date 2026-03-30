"""
DAG factory that generates one DAG per collection.

Reads the specification CSV from GitHub at DAG parse time, groups datasets by
collection, and creates a DAG for each with: configure → collect → transform (per dataset).

This mirrors the pattern in digital-land/airflow-dags/dags/collection_generator.py
"""

from datetime import timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from utils import dag_default_args, get_collections_dict, get_config, load_specification_datasets, push_vpc_config

# Load config and specification
config = get_config()
ecs_cluster = f"{config['env']}-mini-planning-cluster"
task_definition = f"{config['env']}-mini-planning-pipeline-task"
container_name = f"{config['env']}-mini-planning-pipeline"

datasets_dict = load_specification_datasets()
collections = get_collections_dict(datasets_dict.values())

for collection, collection_datasets in collections.items():

    with DAG(
        f"{collection}-collection",
        default_args=dag_default_args,
        description=f"Collection pipeline for {collection}",
        schedule=None,
        catchup=False,
        render_template_as_native_obj=True,
        is_paused_upon_creation=False,
    ) as dag:

        def configure_dag(**kwargs):
            """Push configuration values to XCom for downstream ECS tasks."""
            ti = kwargs["ti"]
            ti.xcom_push(key="env", value=config["env"])

            collection_data_bucket = kwargs["conf"].get(section="custom", key="collection_data_bucket_name")
            ti.xcom_push(key="collection-data-bucket", value=collection_data_bucket)

            push_vpc_config(ti, kwargs["conf"])

        configure_dag_task = PythonOperator(
            task_id="configure-dag",
            python_callable=configure_dag,
            dag=dag,
        )

        # Collect step — runs once per collection, fetches raw data from source URLs
        collect_task = EcsRunTaskOperator(
            task_id=f"{collection}-collect",
            dag=dag,
            execution_timeout=timedelta(minutes=60),
            cluster=ecs_cluster,
            task_definition=task_definition,
            launch_type="FARGATE",
            overrides={
                "containerOverrides": [
                    {
                        "name": container_name,
                        "command": ["./bin/collect.sh"],
                        "environment": [
                            {"name": "COLLECTION_NAME", "value": collection},
                            {"name": "DATASET_NAME", "value": collection},
                            {
                                "name": "SOURCE_URL",
                                "value": datasets_dict.get(collection_datasets[0], {}).get("source_url", ""),
                            },
                            {
                                "name": "DATA_BUCKET",
                                "value": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="collection-data-bucket") }}',
                            },
                        ],
                    }
                ]
            },
            network_configuration={
                "awsvpcConfiguration": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="aws_vpc_config") }}'
            },
        )

        configure_dag_task >> collect_task

        # Transform step — runs once per dataset within the collection
        for dataset in collection_datasets:
            transform_task = EcsRunTaskOperator(
                task_id=f"{dataset}-transform",
                dag=dag,
                execution_timeout=timedelta(minutes=60),
                cluster=ecs_cluster,
                task_definition=task_definition,
                launch_type="FARGATE",
                overrides={
                    "containerOverrides": [
                        {
                            "name": container_name,
                            "command": ["./bin/transform.sh"],
                            "environment": [
                                {"name": "COLLECTION_NAME", "value": collection},
                                {"name": "DATASET_NAME", "value": dataset},
                                {
                                    "name": "DATA_BUCKET",
                                    "value": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="collection-data-bucket") }}',
                                },
                            ],
                        }
                    ]
                },
                network_configuration={
                    "awsvpcConfiguration": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="aws_vpc_config") }}'
                },
            )

            collect_task >> transform_task
