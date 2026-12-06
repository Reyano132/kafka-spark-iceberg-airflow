FROM apache/airflow:3.4.0

# DockerOperator: each Spark batch job runs in its own short-lived container.
RUN pip install --no-cache-dir "apache-airflow==3.4.0" "apache-airflow-providers-docker==4.6.1"
