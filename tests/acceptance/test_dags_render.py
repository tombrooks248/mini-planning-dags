import pytest
from airflow.models import DagBag

DAG_FOLDER = "dags"


def test_dag_rendering():
    """Test that all DAGs parse correctly without running any tasks."""
    dag_bag = DagBag(dag_folder=DAG_FOLDER, include_examples=False)
    assert len(dag_bag.dags) > 0, "No DAGs found in DAG bag!"

    failed_dags = []

    for dag_id, dag in dag_bag.dags.items():
        try:
            assert dag is not None, f"DAG '{dag_id}' is None"
            print(f"{dag_id}: {dag.task_ids}")
        except Exception as e:
            failed_dags.append(f"DAG '{dag_id}' failed to render: {e}")

    if failed_dags:
        pytest.fail("\n".join(failed_dags))


def test_expected_dags_exist():
    """Test that the specification-driven DAGs were generated."""
    dag_bag = DagBag(dag_folder=DAG_FOLDER, include_examples=False)
    dag_ids = list(dag_bag.dags.keys())

    # These should be generated from the specification CSV
    assert "listed-buildings-collection" in dag_ids, "listed-buildings-collection DAG not found"
    assert "conservation-areas-collection" in dag_ids, "conservation-areas-collection DAG not found"
    assert "trigger-all-collections" in dag_ids, "trigger-all-collections DAG not found"
