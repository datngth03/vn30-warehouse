-- Files in this folder run once, when the Postgres volume is first created.
-- Airflow and Superset keep their own metadata apart from the market data.
CREATE DATABASE airflow;
CREATE DATABASE superset;
