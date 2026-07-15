# Airflow image for the lakehouse sandbox.
#   - adds the Docker CLI so DAGs can `docker exec` into the Spark container
#   - adds the Trino provider so Airflow can talk to Trino natively
FROM apache/airflow:2.10.5

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && curl -fsSL https://download.docker.com/linux/static/stable/x86_64/docker-27.5.1.tgz \
    | tar -xz -C /usr/local/bin --strip-components=1 docker/docker \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
USER airflow

# Install the Trino provider WITH Airflow's constraints file, so the pinned
# core Airflow install is never disturbed (without constraints, pip may try to
# pull an incompatible airflow and break the image).
ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.12
RUN pip install --no-cache-dir apache-airflow-providers-trino \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
