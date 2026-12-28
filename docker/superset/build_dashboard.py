"""Create or update the VN30 dashboard through the Superset API.

Usage: docker compose exec superset python /app/build_dashboard.py

Running it again updates the same dashboard, so the script is the source of truth.
"""

import json
import os

import requests

API = "http://localhost:8088/api/v1"
TITLE = "VN30 Market Data"


def connect() -> requests.Session:
    http = requests.Session()
    login = http.post(
        f"{API}/security/login",
        json={
            "username": "admin",
            "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
            "provider": "db",
        },
    )
    login.raise_for_status()
    http.headers["Authorization"] = f"Bearer {login.json()['access_token']}"
    token = http.get(f"{API}/security/csrf_token/")
    token.raise_for_status()
    http.headers["X-CSRFToken"] = token.json()["result"]
    http.headers["Referer"] = API
    return http


def find(http, kind: str, **match) -> int | None:
    filters = [{"col": k, "opr": "eq", "value": v} for k, v in match.items()]
    answer = http.get(f"{API}/{kind}/", params={"q": json.dumps({"filters": filters})})
    answer.raise_for_status()
    rows = answer.json()["result"]
    return rows[0]["id"] if rows else None


def save(http, kind: str, existing: int | None, payload: dict) -> int:
    if existing is None:
        answer = http.post(f"{API}/{kind}/", json=payload)
    else:
        answer = http.put(f"{API}/{kind}/{existing}", json=payload)
    if not answer.ok:
        raise SystemExit(f"{kind}: {answer.status_code} {answer.text}")
    return existing or answer.json()["id"]


def save_database(http) -> int:
    env = os.environ
    uri = (
        f"postgresql+psycopg2://{env['POSTGRES_USER']}:{env['POSTGRES_PASSWORD']}"
        f"@postgres/{env['POSTGRES_DB']}"
    )
    existing = find(http, "database", database_name="VN30 warehouse")
    payload = {"database_name": "VN30 warehouse", "sqlalchemy_uri": uri}
    return save(http, "database", existing, payload)


def save_dataset(http, database: int, schema: str, table: str) -> int:
    existing = find(http, "dataset", table_name=table, schema=schema)
    if existing is not None:
        http.put(f"{API}/dataset/{existing}/refresh").raise_for_status()
        return existing
    payload = {"database": database, "schema": schema, "table_name": table}
    return save(http, "dataset", None, payload)


def metric(sql: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def over_time(kind: str, column: str, metrics: list, grain: str, **extra) -> dict:
    return {
        "viz_type": f"echarts_timeseries_{kind}",
        "x_axis": column,
        "time_grain_sqla": grain,
        "metrics": metrics,
        "groupby": [],
        "row_limit": 10000,
        "truncate_metric": True,
        "show_legend": len(metrics) > 1,
        "rich_tooltip": True,
    } | extra


def table(columns: list, order: str, **extra) -> dict:
    return {
        "viz_type": "table",
        "query_mode": "raw",
        "all_columns": columns,
        "order_by_cols": [json.dumps([order, False])],
        "row_limit": 1000,
        "server_page_length": 10,
        "page_length": 10,
        "table_timestamp_format": "%Y-%m-%d",
    } | extra


def where(sql: str) -> dict:
    return {
        "adhoc_filters": [
            {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": sql}
        ]
    }


DAY = "trading_date"
STOCKS_ONLY = where("symbol <> 'VNINDEX'")

# tab -> rows -> (chart title, dataset, width out of 12, chart settings)
TABS = {
    "Market": [
        [
            (
                "VN-Index close",
                "rpt_market_daily",
                12,
                over_time(
                    "line",
                    DAY,
                    [metric("max(index_close)", "Index")],
                    "P1D",
                    y_axis_format=",.0f",
                    truncateYAxis=True,
                    y_axis_bounds=[None, None],
                ),
            )
        ],
        [
            (
                "Traded value per month (billion VND)",
                "rpt_market_daily",
                6,
                over_time(
                    "bar",
                    DAY,
                    [metric("sum(trade_value) / 1e9", "Billion VND")],
                    "P1M",
                    y_axis_format=",.0f",
                ),
            ),
            (
                "Share of daily moves that were gains, per month",
                "rpt_market_daily",
                6,
                over_time(
                    "line",
                    DAY,
                    [
                        metric(
                            "sum(advancers)::numeric / nullif(sum(advancers + decliners), 0)",
                            "Gains",
                        )
                    ],
                    "P1M",
                    y_axis_format=".0%",
                ),
            ),
        ],
    ],
    "One symbol": [
        [
            (
                "Close and 20-session average (VND)",
                "fct_daily_price",
                12,
                over_time(
                    "line",
                    DAY,
                    [
                        metric("max(close)", "Close"),
                        metric("max(ma20)", "20-session average"),
                    ],
                    "P1D",
                    y_axis_format=",.0f",
                    truncateYAxis=True,
                    y_axis_bounds=[None, None],
                    **STOCKS_ONLY,
                ),
            )
        ],
        [
            (
                "20-session volatility of daily returns",
                "fct_daily_price",
                6,
                over_time(
                    "line",
                    DAY,
                    [metric("max(volatility_20d)", "Volatility")],
                    "P1D",
                    y_axis_format=".1%",
                    **STOCKS_ONLY,
                ),
            ),
            (
                "Shares traded per week",
                "fct_daily_price",
                6,
                over_time(
                    "bar",
                    DAY,
                    [metric("sum(volume)", "Shares")],
                    "P1W",
                    y_axis_format=".3s",
                    **STOCKS_ONLY,
                ),
            ),
        ],
    ],
    "Data quality": [
        [
            (
                "Rows broken per rule",
                "issue",
                6,
                {
                    "viz_type": "table",
                    "query_mode": "aggregate",
                    "groupby": ["source", "severity", "rule"],
                    "metrics": [metric("count(*)", "Rows")],
                    "row_limit": 100,
                },
            ),
            (
                "Do the two sources agree?",
                "fct_reconciliation",
                6,
                {
                    "viz_type": "table",
                    "query_mode": "aggregate",
                    "groupby": ["status"],
                    "metrics": [
                        metric("count(*)", "Sessions"),
                        metric("count(*) / sum(count(*)) over ()", "Share"),
                    ],
                    "column_config": {
                        "Sessions": {"d3NumberFormat": ",d"},
                        "Share": {"d3NumberFormat": ".2%"},
                    },
                    "row_limit": 100,
                },
            ),
        ],
        [
            (
                "Issues to look at",
                "issue",
                6,
                table([DAY, "source", "symbol", "rule", "detail"], DAY),
            ),
            (
                "Prices that disagree",
                "fct_reconciliation",
                6,
                table(
                    [DAY, "symbol", "primary_close", "secondary_close", "close_diff"],
                    DAY,
                    show_cell_bars=False,
                    column_config={
                        "primary_close": {"d3NumberFormat": ",.0f"},
                        "secondary_close": {"d3NumberFormat": ",.0f"},
                        "close_diff": {"d3NumberFormat": "+.2%"},
                    },
                    **where("status = 'mismatch'"),
                ),
            ),
        ],
        [
            (
                "Pipeline steps, newest first",
                "step_run",
                6,
                table(
                    ["started_at", "step", "source", "status", "seconds", "row_count"],
                    "started_at",
                    show_cell_bars=False,
                    table_timestamp_format="%Y-%m-%d %H:%M",
                ),
            ),
            (
                "Freshness and volume checks",
                "check_result",
                6,
                table(["as_of", "check_name", "source", "passed", "detail"], "as_of"),
            ),
        ],
    ],
}


def first_symbol(http, dataset: int) -> str:
    """The symbol the filter starts on."""
    query = {
        "datasource": {"id": dataset, "type": "table"},
        "queries": [
            {
                "columns": ["symbol"],
                "metrics": [],
                "orderby": [["symbol", True]],
                "row_limit": 1,
                "extras": {"where": "symbol <> 'VNINDEX'"},
            }
        ],
        "result_format": "json",
        "result_type": "full",
    }
    answer = http.post(f"{API}/chart/data", json=query)
    answer.raise_for_status()
    rows = answer.json()["result"][0]["data"]
    if not rows:
        raise SystemExit("The warehouse is empty. Run the pipeline first.")
    return rows[0]["symbol"]


def symbol_filter(dataset: int, default: str, tab_id: str, excluded: list[int]) -> dict:
    return {
        "id": "NATIVE_FILTER-symbol",
        "name": "Symbol",
        "type": "NATIVE_FILTER",
        "filterType": "filter_select",
        "targets": [{"datasetId": dataset, "column": {"name": "symbol"}}],
        "scope": {"rootPath": [tab_id], "excluded": excluded},
        "controlValues": {
            "multiSelect": False,
            "enableEmptyFilter": True,
            "defaultToFirstItem": False,
            "inverseSelection": False,
            "searchAllOptions": False,
        },
        "defaultDataMask": {
            "extraFormData": {
                "filters": [{"col": "symbol", "op": "IN", "val": [default]}]
            },
            "filterState": {"value": [default], "label": default},
        },
        "cascadeParentIds": [],
        **STOCKS_ONLY,
    }


def main() -> None:
    http = connect()
    database = save_database(http)
    datasets = {
        name: save_dataset(http, database, schema, name)
        for schema, name in [
            ("warehouse", "rpt_market_daily"),
            ("warehouse", "fct_daily_price"),
            ("warehouse", "fct_reconciliation"),
            ("quality", "issue"),
            ("ops", "step_run"),
            ("ops", "check_result"),
        ]
    }
    default = first_symbol(http, datasets["fct_daily_price"])
    dashboard = save(
        http,
        "dashboard",
        find(http, "dashboard", dashboard_title=TITLE),
        {"dashboard_title": TITLE, "published": True},
    )

    layout = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["TABS"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": TITLE}},
        "TABS": {"type": "TABS", "id": "TABS", "children": [], "parents": ["ROOT_ID"]},
    }
    charts_by_tab: dict[str, list[int]] = {}
    for t, (tab, rows) in enumerate(TABS.items()):
        tab_id = f"TAB-{t}"
        layout["TABS"]["children"].append(tab_id)
        layout[tab_id] = {
            "type": "TAB",
            "id": tab_id,
            "children": [],
            "parents": ["ROOT_ID", "TABS"],
            "meta": {"text": tab},
        }
        charts_by_tab[tab_id] = []
        for r, row in enumerate(rows):
            row_id = f"ROW-{t}-{r}"
            layout[tab_id]["children"].append(row_id)
            layout[row_id] = {
                "type": "ROW",
                "id": row_id,
                "children": [],
                "parents": ["ROOT_ID", "TABS", tab_id],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            }
            for c, (title, dataset, width, settings) in enumerate(row):
                source = f"{datasets[dataset]}__table"
                payload = {
                    "slice_name": title,
                    "viz_type": settings["viz_type"],
                    "datasource_id": datasets[dataset],
                    "datasource_type": "table",
                    "params": json.dumps(settings | {"datasource": source}),
                    "dashboards": [dashboard],
                }
                chart = save(
                    http, "chart", find(http, "chart", slice_name=title), payload
                )
                charts_by_tab[tab_id].append(chart)
                chart_id = f"CHART-{t}-{r}-{c}"
                layout[row_id]["children"].append(chart_id)
                layout[chart_id] = {
                    "type": "CHART",
                    "id": chart_id,
                    "children": [],
                    "parents": ["ROOT_ID", "TABS", tab_id, row_id],
                    "meta": {
                        "chartId": chart,
                        "width": width,
                        "height": 50,
                        "sliceName": title,
                    },
                }

    symbol_tab = f"TAB-{list(TABS).index('One symbol')}"
    others = [c for tab, ids in charts_by_tab.items() if tab != symbol_tab for c in ids]
    chosen = symbol_filter(datasets["fct_daily_price"], default, symbol_tab, others)
    metadata = {
        "native_filter_configuration": [chosen],
        "chart_configuration": {},
        "cross_filters_enabled": False,
    }
    save(
        http,
        "dashboard",
        dashboard,
        {"position_json": json.dumps(layout), "json_metadata": json.dumps(metadata)},
    )
    print(f"Dashboard ready: http://localhost:8088/superset/dashboard/{dashboard}/")


if __name__ == "__main__":
    main()
