# VN30 Market Data Warehouse

A daily data pipeline for the VN30 stocks and the VN-Index. It loads prices from
two sources, checks them against the rules of the Vietnamese market, reconciles
the two sources and serves a dashboard.

**Status:** the demo and the screenshots use synthetic data. The Mendeley file
works after its [broken dates are restored](#the-mendeley-dates). The SSI connector
is written from the public documentation and has not yet run against the real API,
so the two real sources have not been reconciled yet.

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
    F --> H[Freshness and<br>volume checks]
    H -- failed --> I[Alert]
```

Airflow runs these steps at 18:00 on weekdays. Every step can be repeated safely.

- **Idempotent loads.** Loading a batch again changes nothing. An audit table
  accounts for every row: read = rejected + duplicate + inserted + updated + unchanged.
- **Seven quality rules.** Rows with impossible values are held back. Suspicious
  rows, such as a move beyond the 7% HOSE limit, stay in and are flagged.
- **Reconciliation.** A steady gap between the sources is recognised as dividend
  or split adjustment; a gap on one session is reported as a wrong price.
- **Incremental warehouse.** A build redoes only the symbols and dates that
  changed, including late corrections. A test proves the result equals a full
  rebuild. A changed model, rule or source triggers a full rebuild by itself.
- **VN30 membership over time (SCD type 2).** Prices from 2024 are read with the
  basket of 2024. The history covers every change since 2024-02-05, with sources.
- **Monitoring.** Each step records its duration, row count and error. Old or
  incomplete data fails the run and sends an alert.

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

Short of memory? This runs the whole DAG once without the scheduler and the web
page. It needs about 0.5 GB instead of 1.5 GB:

```bash
docker compose --profile airflow run --rm --build airflow bash -c "airflow db migrate && airflow dags test vn30_daily 2025-03-14T11:00:00+00:00"
```

The state of the pipeline, without opening Airflow:

```bash
docker compose run --rm pipeline vn30 status
```

To get alerts, put a Slack webhook in `ALERT_WEBHOOK_URL` in `.env`.

Tests and lint:

```bash
docker compose run --rm pipeline pytest
docker compose run --rm pipeline ruff check .
```

## Use real data

1. Download the [Mendeley VN30 dataset](https://data.mendeley.com/datasets/gwpms6k9y5)
   (CC BY 4.0) into `data/raw/mendeley/`. Keep one file there and do not edit it.
2. Look at it with `docker compose run --rm pipeline vn30 profile data/raw/mendeley/<file>`.
3. Try the Mendeley file alone, in a database of its own:

   ```bash
   docker compose exec postgres createdb -U vn30 vn30_mendeley
   docker compose run --rm -e POSTGRES_DB=vn30_mendeley \
     -e VN30_PRIMARY_SOURCE=mendeley -e VN30_SECONDARY_SOURCE= \
     pipeline vn30 run --from 2000-10-09 --to 2021-07-29
   ```

4. Put your [SSI API](https://developers.ssi.com.vn/docs/getting-started/first-api-call)
   key and secret in `.env`, and set the sources to `ssi` and `mendeley`.
5. Load one month first and check the price unit. Prices must end up in VND.
   If they are off by 1,000, change `SSI_PRICE_SCALE` or `MENDELEY_PRICE_SCALE`.

### The Mendeley dates

The dates in the published file are wrong. Most rows lost their month and show
December of the year before, and every date is also one or two days early. Loaded
as is, most rows would look like duplicates and be dropped.

`src/vn30/sources/mendeley_dates.py` restores them when the file is read. The file
itself is never changed. **The rule is inferred from the file, not published by its
authors.** The evidence for it:

- All 68,516 rows get a weekday, with no duplicate symbol and session.
- The file repeats the VN-Index change on every stock's row. The rule does not use
  it, yet all stocks agree on it for every session.
- The VN-Index close worked out for each session moves by exactly that change from
  one session to the next, 5,036 times in a row. A single misplaced date breaks it.
- The index changes match the news on days such as
  [29 July 2021](https://thoibaotaichinhvietnam.vn/co-phieu-ngan-hang-hoi-phuc-keo-vn-index-tang-gan-17-diem-30912.html)
  (+16.53) and
  [5 February 2018](https://vietnamfinance.vn/tu-ngay-thu-hai-den-toi-nhin-lai-nhung-phien-giam-lich-su-cua-vn-index-d15307.html)
  (−56.33).

The stock prices themselves have not been compared with SSI. The load stops if the
stocks no longer agree on the index, or if sessions have several different prices.

## Upgrade an existing database

`vn30 run` and the Airflow DAG create any missing table themselves, so existing
data stays. The first build after an upgrade is a full one.

## Data model

| Table | One row per | Purpose |
| --- | --- | --- |
| `staging.daily_price` | source, symbol, session | Everything loaded, valid or not |
| `quality.issue` | broken rule | What is wrong and why |
| `quality.load_audit` | load | Control totals |
| `warehouse.fct_daily_price` | symbol, session | Prices, return, 20-session average and volatility |
| `warehouse.dim_symbol` | symbol, membership period | VN30 membership over time |
| `warehouse.dim_date` | calendar day | Calendar with trading sessions |
| `warehouse.fct_reconciliation` | symbol, session | Both closes and the verdict |
| `warehouse.rpt_market_daily` | session | Index, breadth, traded value |
| `ops.step_run` | pipeline step | Duration, row count, error |
| `ops.check_result` | check | Freshness and volume |

## Analysis queries

The files in `analysis/` answer questions about the stocks with plain SQL. Run one
with `vn30 query`, and add `--explain` to see its execution plan:

```bash
docker compose run --rm pipeline vn30 query analysis/max_drawdown.sql
```

| File | Question | Technique |
| --- | --- | --- |
| `max_drawdown.sql` | How far did each stock fall from its peak, and when did it recover? | Running maximum, `LATERAL` |
| `losing_streaks.sql` | What was the longest run of falling sessions? | Gaps and islands |
| `monthly_leaders.sql` | Which stocks beat the index each month? | `DISTINCT ON`, `lag`, `rank` |

## Query tuning

Measured with `EXPLAIN (ANALYZE, BUFFERS)` on the real Mendeley data, 73,553 rows, on
a laptop. A buffer is one 8 KB page read.

| Query | Before | After | Change |
| --- | --- | --- | --- |
| `missing_session` rule after a first load | 50.0 s, 2,046,976 buffers | 0.13 s, 2,136 buffers | `ANALYZE` after each load |
| Newest price of each symbol | 189 ms, 1,286 buffers | 2 ms, 97 buffers | `LATERAL` with `LIMIT 1` instead of `DISTINCT ON` |

The first one was a real problem: the quality step took 40 seconds, and now takes
0.4. The table had just been filled and had no statistics yet. PostgreSQL expected
249 rows where there were 68,546, so it chose a plan that compared 100 million
pairs of rows. The index was fine all along.

An index on `trading_date` also helps queries about all stocks on one session, which
the index on symbol and date cannot serve well.

## Known limits

- VN30 membership is known from 2024-02-05. Before that it is empty, and market
  figures count every loaded stock.
- `dbt/seeds/basket_changes.csv` is kept by hand. HOSE reviews the basket in
  January and July, and sometimes in between.
- A public holiday longer than four days, such as Tet, sets off the freshness
  alert. `VN30_MAX_AGE_DAYS` changes the limit.
- The 7% limit applies to HOSE. Earlier years had narrower limits, so some
  breaches from those years are missed.
- The Mendeley file has closing prices only, ends in July 2021 and is not adjusted
  for splits. A split shows as a large fall and a `price_limit_breach` warning.
- The calendar, reconciliation and market tables are still rebuilt in full. At
  this size that takes under a second.
- Passwords live in `.env` and Airflow has no login. This setup is for one
  computer, not for a server.
