"""Daily run for the session of the day before, Tuesday to Saturday at 10:30.

CafeF often updates the file of a session during the night or the next morning, so
a run on the same evening would miss it. A file that comes later still is picked
up by the next run, because each run reads a week.

Every task can be repeated safely, so retries and backfills need no cleanup.
"""

import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from alerts import notify_failure

RUN = "cd /opt/vn30 && source .venv/bin/activate && "
# Read a week each time, so late files and corrections are picked up.
DAY = "data_interval_end.in_timezone('Asia/Ho_Chi_Minh')"
WINDOW = (
    f"--from {{{{ {DAY}.subtract(days=6).to_date_string() }}}} "
    f"--to {{{{ {DAY}.to_date_string() }}}}"
)
SOURCES = [
    name
    for name in (os.environ["VN30_PRIMARY_SOURCE"], os.getenv("VN30_SECONDARY_SOURCE"))
    if name
]

with DAG(
    dag_id="vn30_daily",
    schedule="30 10 * * 2-6",
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,  # backfills are not counted; vn30 locks for those
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": notify_failure,
    },
) as dag:
    prepare = BashOperator(task_id="prepare", bash_command=RUN + "vn30 init-db")
    quality = BashOperator(task_id="quality", bash_command=RUN + "vn30 quality")
    transform = BashOperator(task_id="transform", bash_command=RUN + "vn30 transform")
    report = BashOperator(task_id="report", bash_command=RUN + "vn30 report")
    # Old or missing data does not improve by asking again, so no retries.
    monitor = BashOperator(
        task_id="monitor",
        bash_command=f"{RUN}vn30 monitor --as-of {{{{ {DAY}.to_date_string() }}}}",
        retries=0,
    )

    for source in SOURCES:
        extract = BashOperator(
            task_id=f"extract_{source}",
            bash_command=f"{RUN}vn30 extract --source {source} {WINDOW}",
        )
        load = BashOperator(
            task_id=f"load_{source}",
            bash_command=f"{RUN}vn30 load --source {source} {WINDOW}",
        )
        prepare >> extract >> load >> quality
    quality >> transform >> [report, monitor]
