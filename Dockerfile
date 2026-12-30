# Custom Apache Airflow 2.10.5 image with Python 3.11 ETL dependencies
# and isolated dbt-core virtualenv (/opt/dbt_venv) to prevent dependency conflicts.
FROM apache/airflow:2.10.5-python3.11

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        libpq-dev \
        git \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Copy dependency specs
COPY --chown=airflow:root requirements.txt /tmp/requirements.txt
COPY --chown=airflow:root requirements-dbt.txt /tmp/requirements-dbt.txt

# Install ETL dependencies using Airflow's official constraints file
ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.11
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    -r /tmp/requirements.txt

# Install dbt Core + dbt-postgres into an isolated virtual environment
RUN python -m venv /opt/dbt_venv \
    && /opt/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

ENV PATH="/opt/airflow/.local/bin:${PATH}"
ENV PYTHONPATH="/opt/airflow/project:${PYTHONPATH}"
