# Contributing Guidelines

Thank you for your interest in contributing to the E-Commerce End-to-End Data Engineering Platform.

## Development Workflow

1. Fork the repository and create a feature branch:
   ```bash
   git checkout -b feature/your-feature-name
   ```
2. Copy `.env.example` to `.env` and set local credentials (never commit `.env`).
3. Make changes following our modular architecture (`ingestion/`, `transformations/`, `dbt_project/`, `airflow/`).
4. Add or update unit/integration tests under `tests/`.
5. Run the test suite:
   ```bash
   python -m unittest discover -s tests -v
   ```
   Or with pytest installed:
   ```bash
   pytest tests/ -v
   ```
6. Ensure no datasets (`*.csv`), secrets (`.env`, `profiles.yml`), database files (`*.db`), or generated logs/reports are staged.
7. Open a Pull Request describing the change, motivation, and test output.

## Code Standards

- Use type hints and docstrings for public modules and functions.
- Never hardcode database credentials or API keys.
- Use parameterized SQL queries to prevent SQL injection.
- Preserve idempotency across all ETL tasks and dbt models.
- Never silently discard invalid records; route them to `data/rejected/` and record them in `audit.rejected_records`.
