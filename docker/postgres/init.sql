-- Airflow metadata database
CREATE USER airflow WITH PASSWORD 'airflow';
CREATE DATABASE airflow OWNER airflow;

-- Iceberg JDBC catalog (table metadata pointers live here, data files live in the warehouse volume)
CREATE USER iceberg WITH PASSWORD 'iceberg';
CREATE DATABASE iceberg_catalog OWNER iceberg;
