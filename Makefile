.PHONY: help setup sample-data validate-data etl dbt-run dbt-test test docker-up docker-down docker-logs clean

PYTHON ?= python
DBT ?= dbt

help:
	@echo "E-Commerce End-to-End Data Engineering Platform"
	@echo "  make sample-data    - Generate realistic synthetic Olist-compatible demo CSVs"
	@echo "  make validate-data  - Validate dataset files for current DATA_SOURCE_MODE"
	@echo "  make etl            - Run full Bronze -> Silver -> Gold -> Audit ETL pipeline"
	@echo "  make dbt-run        - Run dbt staging and mart models"
	@echo "  make dbt-test       - Run dbt data quality tests"
	@echo "  make test           - Run automated unit, integration, and pipeline tests"
	@echo "  make docker-up      - Start PostgreSQL, Airflow, and Metabase with Docker Compose"
	@echo "  make docker-down    - Stop Docker services safely (volumes preserved)"
	@echo "  make docker-logs    - Tail Docker Compose service logs"
	@echo "  make clean          - Remove temporary caches (does not delete raw data)"

sample-data:
	$(PYTHON) scripts/generate_sample_data.py

validate-data:
	$(PYTHON) scripts/validate_dataset.py

etl:
	$(PYTHON) scripts/run_pipeline.py

dbt-run:
	cd dbt_project && $(DBT) run --profiles-dir .

dbt-test:
	cd dbt_project && $(DBT) test --profiles-dir .

test:
	$(PYTHON) -m unittest discover -s tests -v

docker-up:
	docker compose up -d --build

docker-down:
	docker compose down

docker-logs:
	docker compose logs -f --tail=100

clean:
	$(PYTHON) -c "import pathlib, shutil; [shutil.rmtree(p, ignore_errors=True) for p in pathlib.Path('.').rglob('__pycache__')]"
