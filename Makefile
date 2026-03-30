ifeq ($(ENVIRONMENT),)
ENVIRONMENT='development'
endif

init:
	pip install --upgrade pip
	pip install -r requirements/dev-requirements.txt

dags/config.json:
	python bin/generate_dag_config.py --env=$(ENVIRONMENT)

test: test-acceptance

test-acceptance: dags/config.json
	python -m pytest tests/acceptance -v

lint:
	black --check --line-length 180 dags/ tests/ bin/
	flake8 dags/ tests/ bin/

format:
	black --line-length 180 dags/ tests/ bin/

# Deploy DAGs to MWAA S3 bucket
# Usage: make deploy DAGS_BUCKET=development-mini-planning-dags
deploy:
	aws s3 sync ./dags s3://$(DAGS_BUCKET)/dags \
		--delete \
		--exclude '.git/*' \
		--exclude '*/__pycache__/*'
