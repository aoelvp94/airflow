# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Example Airflow Dag that reads from and writes to Google Cloud Storage with DuckDB.
"""

from __future__ import annotations

import json
import os
from datetime import datetime

from airflow.providers.duckdb.operators.duckdb import DuckDBExecuteQueryOperator
from airflow.providers.google.cloud.hooks.duckdb import GoogleDuckDBHook
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.gcs import GCSCreateBucketOperator, GCSDeleteBucketOperator

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import DAG, task
else:
    # Airflow 2 path
    from airflow.decorators import task  # type: ignore[attr-defined,no-redef]
    from airflow.models.dag import DAG  # type: ignore[attr-defined,no-redef,assignment]

try:
    from airflow.sdk import TriggerRule
except ImportError:
    # Compatibility for Airflow < 3.1
    from airflow.utils.trigger_rule import TriggerRule  # type: ignore[no-redef,attr-defined]

from system.google import DEFAULT_GCP_SYSTEM_TEST_PROJECT_ID

ENV_ID = os.environ.get("SYSTEM_TESTS_ENV_ID", "default")
PROJECT_ID = os.environ.get("SYSTEM_TESTS_GCP_PROJECT") or DEFAULT_GCP_SYSTEM_TEST_PROJECT_ID

DAG_ID = "gcs_duckdb"

BUCKET_NAME = f"bucket_{DAG_ID}_{ENV_ID}"

SAMPLE_DATA = """category,price,quantity
widgets,9.99,10
widgets,19.99,3
gadgets,4.50,20
"""

# The operator picks its hook from the connection type, so pointing it at a ``duckdb_google`` connection
# is the whole of the Google wiring. Defined here as an env var so every task process sees it, and in
# JSON rather than URI form because a URI scheme cannot contain '_' (RFC 3986).
DUCKDB_GOOGLE_CONN_ID = GoogleDuckDBHook.default_conn_name
os.environ.setdefault(
    f"AIRFLOW_CONN_{DUCKDB_GOOGLE_CONN_ID.upper()}",
    json.dumps({"conn_type": GoogleDuckDBHook.conn_type}),
)


@task
def upload_sample_data():
    GCSHook().upload(bucket_name=BUCKET_NAME, object_name="sales/sales.csv", data=SAMPLE_DATA)


@task
def verify_summary():
    """Read the summary back through the hook to prove the round trip to GCS worked."""
    with GoogleDuckDBHook().get_conn() as conn:
        rows = conn.execute(
            f"SELECT category FROM read_parquet('gs://{BUCKET_NAME}/summary/revenue.parquet')"
            " ORDER BY revenue DESC"
        ).fetchall()

    if rows != [("widgets",), ("gadgets",)]:
        raise ValueError(f"Unexpected summary contents: {rows}")


with DAG(
    DAG_ID,
    schedule="@once",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["gcs", "duckdb", "example"],
) as dag:
    create_bucket = GCSCreateBucketOperator(
        task_id="create_bucket", bucket_name=BUCKET_NAME, project_id=PROJECT_ID
    )

    # [START howto_operator_google_duckdb]
    summarize_sales = DuckDBExecuteQueryOperator(
        task_id="summarize_sales",
        conn_id=DUCKDB_GOOGLE_CONN_ID,
        sql=f"""
            COPY (
                SELECT category, SUM(price * quantity) AS revenue
                FROM read_csv('gs://{BUCKET_NAME}/sales/*.csv')
                GROUP BY category
                ORDER BY revenue DESC
            ) TO 'gs://{BUCKET_NAME}/summary/revenue.parquet' (FORMAT PARQUET)
        """,
    )
    # [END howto_operator_google_duckdb]

    delete_bucket = GCSDeleteBucketOperator(
        task_id="delete_bucket", bucket_name=BUCKET_NAME, trigger_rule=TriggerRule.ALL_DONE
    )

    (
        # TEST SETUP
        create_bucket
        >> upload_sample_data()
        # TEST BODY
        >> summarize_sales
        >> verify_summary()
        # TEST TEARDOWN
        >> delete_bucket
    )

    from tests_common.test_utils.watcher import watcher

    # This test needs watcher in order to properly mark success/failure
    # when "tearDown" task with trigger rule is part of the DAG
    list(dag.tasks) >> watcher()


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)
