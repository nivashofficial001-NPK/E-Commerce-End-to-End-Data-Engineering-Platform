"""Pipeline structural tests (Airflow DAG syntax/structure, dbt models, SQL security)."""

from __future__ import annotations

import ast
import sys
import unittest
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))


class TestPipelineArtifacts(unittest.TestCase):
    def test_airflow_dag_syntax_and_required_tasks(self) -> None:
        dag_path = BASE_DIR / "airflow" / "dags" / "ecommerce_data_pipeline.py"
        self.assertTrue(dag_path.is_file())
        source = dag_path.read_text(encoding="utf-8")
        # Must parse cleanly as valid Python AST even without Airflow installed
        ast.parse(source, filename=str(dag_path))
        required_tasks = [
            "check_source_files",
            "validate_source_files",
            "extract_data",
            "load_bronze",
            "transform_silver",
            "run_dbt_models",
            "validate_gold",
            "generate_pipeline_report",
        ]
        for task_id in required_tasks:
            self.assertIn(f'task_id="{task_id}"', source, f"Missing DAG task: {task_id}")
        self.assertIn('catchup=False', source)
        self.assertIn('"retries": 2', source)

    def test_dbt_required_models_exist(self) -> None:
        dbt_dir = BASE_DIR / "dbt_project"
        expected_files = [
            "dbt_project.yml",
            "profiles.yml.example",
            "models/staging/sources.yml",
            "models/staging/schema.yml",
            "models/staging/stg_customers.sql",
            "models/staging/stg_orders.sql",
            "models/staging/stg_products.sql",
            "models/staging/stg_order_items.sql",
            "models/staging/stg_payments.sql",
            "models/staging/stg_reviews.sql",
            "models/staging/stg_sellers.sql",
            "models/marts/schema.yml",
            "models/marts/dimensions/dim_customers.sql",
            "models/marts/dimensions/dim_products.sql",
            "models/marts/dimensions/dim_sellers.sql",
            "models/marts/dimensions/dim_date.sql",
            "models/marts/facts/fact_orders.sql",
            "models/marts/facts/fact_order_items.sql",
            "models/marts/facts/fact_payments.sql",
            "models/marts/facts/fact_reviews.sql",
            "macros/generate_schema_name.sql",
        ]
        for rel in expected_files:
            self.assertTrue((dbt_dir / rel).is_file(), f"Missing dbt artifact: {rel}")

    def test_no_hardcoded_secrets_in_compose_or_profiles(self) -> None:
        compose = (BASE_DIR / "docker-compose.yml").read_text(encoding="utf-8")
        profiles_ex = (BASE_DIR / "dbt_project" / "profiles.yml.example").read_text(encoding="utf-8")
        self.assertIn("env_var('POSTGRES_DW_PASSWORD')", profiles_ex)
        self.assertIn("${POSTGRES_DW_PASSWORD:?", compose)
        self.assertFalse((BASE_DIR / ".env").exists(), "Real .env should not be pre-created/committed.")

    def test_dashboard_sql_files_present(self) -> None:
        queries_dir = BASE_DIR / "dashboard" / "queries"
        files = sorted(p.name for p in queries_dir.glob("*.sql"))
        self.assertEqual(len(files), 5)


if __name__ == "__main__":
    unittest.main()
