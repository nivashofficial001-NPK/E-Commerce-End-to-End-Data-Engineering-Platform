#!/bin/bash
set -euo pipefail

# Initializes logical databases and least-privilege roles on PostgreSQL 16.
# All passwords come strictly from environment variables (never hardcoded).

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    -- Roles
    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = '${POSTGRES_DW_USER}') THEN
            EXECUTE format('CREATE ROLE %I LOGIN PASSWORD %L', '${POSTGRES_DW_USER}', '${POSTGRES_DW_PASSWORD}');
        END IF;
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = '${POSTGRES_BI_USER}') THEN
            EXECUTE format('CREATE ROLE %I LOGIN PASSWORD %L', '${POSTGRES_BI_USER}', '${POSTGRES_BI_PASSWORD}');
        END IF;
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = '${POSTGRES_AIRFLOW_USER}') THEN
            EXECUTE format('CREATE ROLE %I LOGIN PASSWORD %L', '${POSTGRES_AIRFLOW_USER}', '${POSTGRES_AIRFLOW_PASSWORD}');
        END IF;
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = '${MB_DB_USER}') THEN
            EXECUTE format('CREATE ROLE %I LOGIN PASSWORD %L', '${MB_DB_USER}', '${MB_DB_PASS}');
        END IF;
    END
    \$\$;

    -- Logical databases
    SELECT format('CREATE DATABASE %I OWNER %I', '${POSTGRES_DW_DB}', '${POSTGRES_DW_USER}')
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${POSTGRES_DW_DB}')\gexec

    SELECT format('CREATE DATABASE %I OWNER %I', '${POSTGRES_AIRFLOW_DB}', '${POSTGRES_AIRFLOW_USER}')
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${POSTGRES_AIRFLOW_DB}')\gexec

    SELECT format('CREATE DATABASE %I OWNER %I', '${MB_DB_DBNAME}', '${MB_DB_USER}')
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${MB_DB_DBNAME}')\gexec
EOSQL

# Apply warehouse schemas and least-privilege BI grants inside ecommerce_dw
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DW_DB" <<-EOSQL
    CREATE SCHEMA IF NOT EXISTS bronze AUTHORIZATION ${POSTGRES_DW_USER};
    CREATE SCHEMA IF NOT EXISTS silver AUTHORIZATION ${POSTGRES_DW_USER};
    CREATE SCHEMA IF NOT EXISTS gold AUTHORIZATION ${POSTGRES_DW_USER};
    CREATE SCHEMA IF NOT EXISTS audit AUTHORIZATION ${POSTGRES_DW_USER};

    -- Restrict public access
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;

    -- Least-privilege read-only access for Metabase BI user (gold schema only)
    GRANT CONNECT ON DATABASE ${POSTGRES_DW_DB} TO ${POSTGRES_BI_USER};
    GRANT USAGE ON SCHEMA gold TO ${POSTGRES_BI_USER};
    GRANT SELECT ON ALL TABLES IN SCHEMA gold TO ${POSTGRES_BI_USER};
    ALTER DEFAULT PRIVILEGES FOR ROLE ${POSTGRES_DW_USER} IN SCHEMA gold
        GRANT SELECT ON TABLES TO ${POSTGRES_BI_USER};
EOSQL

for sql_file in /docker-entrypoint-initdb.d/schemas/*.sql; do
    if [ -f "$sql_file" ]; then
        echo "Applying warehouse DDL: $sql_file"
        psql -v ON_ERROR_STOP=1 --username "$POSTGRES_DW_USER" --dbname "$POSTGRES_DW_DB" -f "$sql_file"
    fi
done

echo "PostgreSQL initialization completed successfully."
