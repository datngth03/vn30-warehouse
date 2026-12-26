# The pipeline alone: Python code plus dbt. Small enough for a laptop.
FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir -e ".[dbt,dev]"
