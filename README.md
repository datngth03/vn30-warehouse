# VN30 Market Data Warehouse

A data pipeline for the daily prices of the VN30 stocks and the VN-Index. It loads
them from two sources, checks them against the rules of the Vietnamese market,
reconciles the two sources and serves a dashboard.

**Status:** it has run on real prices from 28 July 2000 to 25 December 2026, with
CafeF as the main source and a Mendeley dataset as the second one. The two are
reconciled from October 2000 to July 2021, the period both cover. See
[what the real data showed](#what-the-real-data-showed). The demo and the screenshots
use synthetic data.

![Data quality page, demo data](docs/images/data-quality.png)

## How it works

```mermaid
flowchart LR
    A[CafeF files<br>Mendeley file] --> B[Data lake<br>Parquet batches]
    B --> C[staging<br>PostgreSQL]
    C --> D{Quality rules}
    D -- error --> E[quarantine]
    D -- valid --> F[Warehouse<br>dbt star schema]
    F --> G[Superset<br>dashboard]
    C --> H[Freshness and<br>volume checks]
    H -- failed --> I[Run marked<br>as failed]
```

An Airflow DAG runs these steps in order. Every step can be repeated safely.

- **Automatic price collection.** The history comes from files downloaded once by
  hand; the pipeline fetches later sessions from CafeF itself. A timeout or an overloaded
  server is tried again with longer and longer waits.
- **Catching up.** The DAG, like `vn30 extract` without `--from`, reads from a week before
  the newest session it has. Late files and corrections are picked up, and a long stop
  leaves no gap.
- **Data lake.** Each extract is saved as one Parquet file per source and period, with
  our stocks picked and prices in VND. The originals stay unchanged: the history in
  `data/raw`, and every session file in the lake, with each corrected version next to the
  first. A file fetched a week or more after its session is final and is not asked for again.
- **Idempotent loads.** Loading a batch again changes nothing. An audit table
  accounts for every row: read = rejected + duplicate + inserted + updated + unchanged.
  Each part is counted on its own, so a load that loses a row fails and is undone.
  A lock keeps two runs from writing at the same time.
- **Eight quality rules.** Rows with impossible values and index rows copied from the
  day before are held back. A move beyond the limit of the exchange (7% on HOSE), a
  duplicate or a missing session is flagged as a warning.
- **Reconciliation.** A steady gap between the sources is recognised as dividend
  or split adjustment; a gap on one session is reported as a wrong price. The second
  source fills the sessions for which the main one has no valid price.
- **Price metrics.** Daily return, 20-session average and 20-session volatility,
  computed within each source. A move beyond the daily limit gets no return, so a
  split does not pass for a loss. A return always starts at the session before, so a
  session filled by the second source is not counted twice.
- **Incremental warehouse.** A build redoes only the symbols and dates that
  changed, including late corrections. A test proves the result equals a full
  rebuild. A changed model, rule or source triggers a full rebuild by itself. The
  dimensions, the reconciliation and the market report are small and are rebuilt in
  full each time.
- **VN30 membership over time (SCD type 2).** Prices from 2024 are read with the
  basket of 2024. The history covers every change since 2024-02-05, with sources.
- **Monitoring.** Each step records its duration, row count and error, and
  `vn30 status` prints the last ten runs and the step that failed. If the main source is
  old or incomplete, the run is marked as failed and the reason is logged.
- **Dashboard as code.** A script builds the Superset dashboard with three tabs: the
  market, one symbol and data quality. Running it again updates the same dashboard.
- **Analysis queries.** SQL files for drawdowns, losing streaks and monthly leaders, run
  with `vn30 query`. See [analysis queries](#analysis-queries).
- **Continuous integration.** Every push runs the linter, the tests, the pipeline on
  demo data and the whole Airflow DAG once.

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

Tests and lint:

```bash
docker compose run --rm pipeline pytest
docker compose run --rm pipeline ruff check .
```

## Use real data

1. From the [CafeF data page](https://cafef.vn/du-lieu/du-lieu-download.chn), download
   the history of unadjusted stock prices (`CafeF.SolieuGD.Raw.Upto<date>.zip`) and of
   the indices (`CafeF.Index.Upto<date>.zip`) into `data/raw/cafef/`. No account is
   needed. CafeF offers the data for reference only, so do not publish it.
   The pipeline itself downloads the sessions after that date, two small files a day,
   and six sessions of January 2023 that the history lacks. It fetches 40 weekdays at
   most, so a longer gap needs a newer history.
2. Download the [Mendeley VN30 dataset](https://data.mendeley.com/datasets/gwpms6k9y5)
   (CC BY 4.0) into `data/raw/mendeley/`. Keep one file there and do not edit it.
   `docker compose run --rm pipeline vn30 profile data/raw/mendeley/<file>` describes it.
3. Run both in a database of their own, so the demo stays as it is:

   ```bash
   docker compose exec postgres createdb -U vn30 vn30_real
   docker compose run --rm -e POSTGRES_DB=vn30_real \
     -e VN30_PRIMARY_SOURCE=cafef -e VN30_SECONDARY_SOURCE=mendeley \
     pipeline vn30 run --from 2000-07-28 --to 2026-12-25
   ```

4. Point the dashboard at that database:

   ```bash
   docker compose exec -e POSTGRES_DB=vn30_real superset python /app/build_dashboard.py
   ```

### What the real data showed

The pipeline loaded 134,386 rows from CafeF and 73,553 from the Mendeley file. A first
run takes two to four minutes on a laptop. A second run changed no row.

- **The two sources agree on every close they share**, 73,267 in all. Agreement this
  exact suggests that the Mendeley file was taken from CafeF or from the same feed. It
  confirms the restored dates, but it is no independent check of the prices.
- **297 CafeF rows contradict themselves.** Most have an opening price outside the
  range of the day. They are held back, and the Mendeley close fills 281 of them.
- **Whole sessions are missing from the CafeF history.** The `missing_session` rule
  found the index but almost no stocks on seven days. The daily files fill six of them,
  5 to 12 January 2023, which cut the warnings from 506 to 278. There is no daily file
  for 3 February 2025, and the one for 14 August 2025 lacks the same ten stocks.
- **The index has three sessions that never took place.** The rows for 27 to 29 May
  2008 repeat the prices and the volume of the day before, and no stock traded. Now the
  `repeated_index` rule holds such rows back. The first version also closed the market
  on 27 March 2009, when only the index was copied and stocks did trade.
- **Splits looked like losses.** A move beyond the daily limit is nearly always a split
  or a dividend, so its return is left empty. The worst fall of HPG went from 90.5% to
  76.3%.
- **The limit depends on the exchange.** BSR and GVR first traded on UPCOM, with a limit
  of 15%, and the stock SSI in Hanoi, with 10%. Judged by the 7% of HOSE, 82 normal
  moves had lost their return.
- **Filled sessions were counted twice.** After a session filled from Mendeley, the
  CafeF return spanned two sessions, which made 177 returns wrong. Now it comes from
  Mendeley too, or stays empty. A test multiplies the returns up and compares them with
  the prices.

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

- CafeF has the same close for 68,511 of the 68,516 rows and no price for the other
  five. When the dates are moved by a single session, only 29% still agree.

The load stops if the stocks no longer agree on the index, or if sessions have
several different prices.

## When a run fails

`vn30 status` shows which step failed and why. Every step can be repeated, so after the
cause is gone, the same command finishes the work.

| What happened | What the pipeline does | What to do |
| --- | --- | --- |
| CafeF is slow or overloaded | Tries four times, then the extract fails | Run it again later |
| CafeF sends an error page instead of a zip file | The extract stops and saves nothing | Run it again later |
| dbt fails after the load | Prices stay loaded, the warehouse keeps its old rows | Fix the model, run it again |
| The computer was off for weeks | The next DAG run reads from a week before the newest session | Nothing. Above 40 weekdays, add a newer history file |
| A past price was wrong | A repeated load updates only the rows that changed | `vn30 extract` and `vn30 load` with `--from` and `--to`, then `vn30 quality` and `vn30 transform` |
| The file has other column names | The extract stops and names the missing columns | Adapt `HEADERS` in `cafef.py` |

## Where a number comes from

```mermaid
flowchart LR
    O[Original files] --> P[Parquet batch] --> S[staging.daily_price]
    S --> V[stg_valid_prices]
    Q[quality.issue] --> V
    V --> M[int_price_metrics]
    M --> F[fct_daily_price]
    M --> R[fct_reconciliation]
    V --> D[dim_symbol<br>dim_date]
    B[basket_changes] --> D
    D --> F
    F --> K[rpt_market_daily]
```

A price and the load that last wrote it have the same `loaded_at`. This leads from any
price to its batch file and to the run in `ops.step_run`:

```sql
SELECT p.close, a.batch, a.run_id
FROM staging.daily_price AS p
JOIN quality.load_audit AS a USING (source, loaded_at)
WHERE p.source = 'demo_a' AND p.symbol = 'DEMO01' AND p.trading_date = '2025-04-01';
```

Loads from before this was added have no `run_id`.

## Upgrade an existing database

`vn30 run` and the Airflow DAG add any missing table or column themselves, so existing
data stays. Before a single step by hand, such as `vn30 load`, run `vn30 init-db` once.
The first build after an upgrade is a full one.

## Data model

| Table | One row per | Purpose |
| --- | --- | --- |
| `staging.daily_price` | source, symbol, session | Everything loaded, valid or not |
| `quality.issue` | broken rule | What is wrong and why |
| `quality.load_audit` | load | Control totals, batch file and run |
| `warehouse.fct_daily_price` | symbol, session | Prices, return, 20-session average and volatility |
| `warehouse.dim_symbol` | symbol, membership period | VN30 membership over time |
| `warehouse.dim_date` | calendar day | Calendar with trading sessions |
| `warehouse.fct_reconciliation` | symbol, session | Both closes and the verdict |
| `warehouse.rpt_market_daily` | session | Index, breadth, traded value (close × volume) |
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
| `monthly_leaders.sql` | Which three stocks rose most in each of the last 12 months, and how far ahead of the index? | Compounded returns, `rank` |

## Query tuning

Measured with `EXPLAIN (ANALYZE, BUFFERS)` on the real Mendeley data, 73,553 rows, on
a laptop. A buffer is one 8 KB page read.

| Query | Before | After | Change |
| --- | --- | --- | --- |
| `missing_session` rule after a first load | 50.0 s, 2,046,976 buffers | 0.13 s, 2,136 buffers | `ANALYZE` after each load |
| Newest price of each symbol | 189 ms, 1,286 buffers | 2 ms, 97 buffers | `LATERAL` with `LIMIT 1` instead of `DISTINCT ON` |

The first one was a real problem: the quality step took 40 seconds on this data, and
now takes 0.4. The table had just been filled and had no statistics yet. PostgreSQL
expected 249 rows where there were 68,546, so it chose a plan that compared 100
million pairs of rows. The index was fine all along.

An index on `trading_date` also helps queries about all stocks on one session, which
the index on symbol and date cannot serve well.

## Known limits

- VN30 membership is known from 2024-02-05. Before that it is empty, and market
  figures count every loaded stock.
- `dbt/seeds/basket_changes.csv` is kept by hand. HOSE reviews the basket in
  January and July, and sometimes in between.
- A public holiday longer than four days, such as Tet, fails the freshness
  check. `VN30_MAX_AGE_DAYS` changes the limit.
- In earlier years the limits were narrower than today, so some breaches from those
  years are missed. A warning can also be false: UPCOM measures from the average price
  of the day before, a first day on an exchange has a wider limit, and after a missing
  session the move covers more than one day.
- Neither source is adjusted for splits and dividends. Returns skip the moves beyond
  the limit, but a smaller adjustment still counts as a fall, and the 20-session
  average mixes prices from before and after a split.
- The Mendeley file has closing prices only and ends on 29 July 2021.
- Passwords live in `.env` and Airflow has no login. This setup is for one
  computer, not for a server.
