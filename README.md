# mini-planning-dags

Airflow DAGs for the mini planning data pipeline. Synced to S3 for MWAA.

Mirrors the pattern from [digital-land/airflow-dags](https://github.com/digital-land/airflow-dags).

## How it works

`collection_generator.py` fetches the specification CSV from GitHub at DAG parse time and dynamically generates one DAG per collection. Each DAG runs:

```
configure-dag → {collection}-collect (ECS) → {dataset}-transform (ECS, per dataset)
```

## Local development

```bash
make init
make dags/config.json
make test
```

## Deploy to MWAA

```bash
make deploy DAGS_BUCKET=development-mini-planning-dags
```

Or push to `main` to trigger the GitHub Actions deploy workflow.
