# VN30 Market Data Warehouse

A daily data pipeline for the VN30 stocks and the VN-Index. It loads prices from
two sources, checks them against the rules of the Vietnamese market, reconciles
the two sources and serves a dashboard.

**Status:** the whole pipeline runs on synthetic demo data. The SSI and Mendeley
connectors are written from their public documentation and covered by unit tests,
but have not yet run against the real sources.

![Data quality page, demo data](docs/images/data-quality.png)

## How it works

```mermaid
flowchart LR
    A[SSI API<br>Mendeley file] --> B[Data lake<br>Parquet batches]
    B --> C[staging<br>PostgreSQL]
    C --> D{Quality rules}
    D -- error --> E[quarantine]
    D -- valid --> F[Warehouse<br>dbt star schema]
    F --> G[Superset<br>dashboard]
```

Airflow runs these steps at 18:00 on weekdays. Every step can be repeated safely.

- **Idempotent loads.** Loading a batch again changes nothing. An audit table
  accounts for every row: read = rejected + duplicate + inserted + updated + unchanged.
- **Seven quality rules.** Rows with impossible values are held back. Suspicious
  rows, such as a move beyond the 7% HOSE limit, stay in and are flagged.
- **Reconciliation.** A steady gap between the sources is recognised as dividend
  or split adjustment; a gap on one session is reported as a wrong price.

## Run the demo

Requires Docker with Compose. No key or download needed.

```bash
cp .env.example .env      # Windows PowerShell: copy .env.example .env
docker compose build pipeline
docker compose run --rm pipeline vn30 run --from 2024-01-01 --to 2026-12-24
```

The last step prints the row counts, issues and reconciliation result.

Dashboard at <http://localhost:8088> (user `admin`, password from `.env`):

```bash
docker compose --profile superset up -d --build --wait
docker compose exec superset python /app/build_dashboard.py
```

Airflow at <http://localhost:8080>:

```bash
docker compose --profile airflow up -d --build --wait
docker compose exec airflow airflow dags unpause vn30_daily
docker compose exec airflow airflow backfill create --dag-id vn30_daily \
    --from-date 2025-03-05 --to-date 2025-03-12
```

Tests and lint:

```bash
docker compose run --rm pipeline pytest
docker compose run --rm pipeline ruff check .
```

## Use real data

1. Download the [Mendeley VN30 dataset](https://data.mendeley.com/datasets/gwpms6k9y5)
   (CC BY 4.0, July 2000 to July 2021) into `data/raw/mendeley/`. Keep one file there.
2. Look at it with `docker compose run --rm pipeline vn30 profile data/raw/mendeley/<file>`.
   If its headers are unusual, add them to `ALIASES` in `src/vn30/sources/mendeley.py`.
3. Put your [SSI API](https://developers.ssi.com.vn/docs/getting-started/first-api-call)
   key and secret in `.env`, and set the sources to `ssi` and `mendeley`.
4. Load one month first and check the price unit. Prices must end up in VND.
   If they are off by 1,000, change `SSI_PRICE_SCALE` or `MENDELEY_PRICE_SCALE`.

## Data model

| Table | One row per | Purpose |
| --- | --- | --- |
| `staging.daily_price` | source, symbol, session | Everything loaded, valid or not |
| `quality.issue` | broken rule | What is wrong and why |
| `quality.load_audit` | load | Control totals |
| `warehouse.fct_daily_price` | symbol, session | Prices, return, 20-session average and volatility |
| `warehouse.dim_symbol`, `dim_date` | symbol, calendar day | Dimensions |
| `warehouse.fct_reconciliation` | symbol, session | Both closes and the verdict |
| `warehouse.rpt_market_daily` | session | Index, breadth, traded value |

## Known limits

- `config/symbols.txt` holds today's basket. Using it for past years ignores the
  stocks that left the VN30, so it must not be used to judge past performance.
- The 7% limit applies to HOSE. Earlier years had narrower limits, so some
  breaches from those years are missed.
- Every run rebuilds the warehouse in full. That takes seconds at this size; a
  much larger table would need incremental models.
- Passwords live in `.env` and Airflow has no login. This setup is for one
  computer, not for a server.
