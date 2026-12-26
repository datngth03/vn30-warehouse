FROM apache/superset:6.1.0
USER root
RUN uv pip install --python /app/.venv/bin/python psycopg2-binary==2.9.10
USER superset
COPY docker/superset/superset_config.py /app/pythonpath/
COPY docker/superset/build_dashboard.py /app/
