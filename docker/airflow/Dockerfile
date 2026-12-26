FROM apache/airflow:3.4.1-python3.12
# The pipeline gets its own environment, so dbt and pandas versions can never
# clash with the ones Airflow needs.
USER root
# The lake folder must exist here: a new volume copies its owner from the image.
RUN mkdir -p /opt/vn30/data/lake && chown -R airflow /opt/vn30
USER airflow
WORKDIR /opt/vn30
COPY --chown=airflow pyproject.toml ./
COPY --chown=airflow src ./src
RUN python -m venv .venv \
    && PIP_USER=false .venv/bin/pip install --no-cache-dir ".[dbt]"
COPY --chown=airflow config ./config
COPY --chown=airflow dbt ./dbt
