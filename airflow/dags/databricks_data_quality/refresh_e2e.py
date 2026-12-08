"""Exercise Data Quality refresh, deferred execution and retry on a prepared snapshot monitor."""

import os
from datetime import timedelta

from airflow.providers.databricks.operators.data_quality import DatabricksDataQualityRefreshOperator
from airflow.providers.databricks.operators.databricks import DatabricksSQLStatementsOperator
from airflow.sdk import DAG

TABLE = os.environ["DQ_TABLE"]
WAREHOUSE = os.environ["DATABRICKS_WAREHOUSE_ID"]


class RetryAfterSubmission(DatabricksDataQualityRefreshOperator):
    """Interrupt the first try just after the mixin persists the real submission."""

    def poll_until_complete(self, external_id, context):
        if context["ti"].try_number == 1:
            raise RuntimeError(f"E2E retry after saving refresh {external_id['refresh_id']}")
        return super().poll_until_complete(external_id, context)


def sql(task_id, statement):
    return DatabricksSQLStatementsOperator(
        task_id=task_id,
        warehouse_id=WAREHOUSE,
        statement=statement,
        wait_for_termination=True,
        deferrable=False,
        timeout=300,
    )


def check_average(expected):
    return sql(
        f"verify_mean_{expected}",
        f"SELECT assert_true(avg IS NOT NULL AND avg = {expected}) FROM "
        f"(SELECT (SELECT avg FROM {TABLE}_profile_metrics WHERE column_name='importe' "
        f"ORDER BY window.end DESC LIMIT 1) AS avg) WHERE true",
    )


with DAG(
    "databricks_data_quality_e2e",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["databricks", "data-quality", "pr-77477"],
) as dag:
    normal = DatabricksDataQualityRefreshOperator(
        task_id="refresh_normal", table_name=TABLE, deferrable=False, polling_period_seconds=10
    )
    insert = sql("append_60", f"INSERT INTO {TABLE} VALUES (60)")
    deferred = DatabricksDataQualityRefreshOperator(
        task_id="refresh_deferrable", table_name=TABLE, deferrable=True, polling_period_seconds=10
    )
    retry = RetryAfterSubmission(
        task_id="retry_and_reconnect",
        table_name=TABLE,
        deferrable=True,
        polling_period_seconds=10,
        retries=1,
        retry_delay=timedelta(seconds=15),
    )
    normal >> check_average(15) >> insert >> deferred >> check_average(30) >> retry
