"""Hai DAG điều phối pipeline. Mỗi task chỉ là một lời gọi HTTP idempotent tới service pipeline;
dữ liệu không đi qua Airflow. Contract vi phạm (HTTP 422) -> AirflowFailException: fail ngay, KHÔNG retry."""
import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE = os.environ.get("PIPELINE_URL", "http://pipeline:8000")


def call(step: str, **ctx):
    r = requests.post(f"{PIPELINE}/steps/{step}", timeout=300,
                      headers={"Authorization": f"Bearer {os.environ['PIPELINE_TOKEN']}"},
                      json={"airflow_run_id": ctx["run_id"]})
    if r.status_code == 422:
        raise AirflowFailException(f"{step}: contract vi phạm: {r.text[:2000]}")
    r.raise_for_status()
    body = r.json()
    print(f"{step} -> {body}")
    return body


def changed(step: str, **ctx) -> bool:
    return bool(call(step, **ctx).get("changed"))  # False -> bỏ qua các task sau (DAG dừng sớm)


DEFAULTS = {"retries": 2, "retry_delay": timedelta(seconds=10), "owner": "vin-day28"}

with DAG("lakehouse_cdc", schedule="* * * * *", start_date=datetime(2026, 1, 1), catchup=False,
         max_active_runs=1, default_args=DEFAULTS, dagrun_timeout=timedelta(minutes=10),
         tags=["day28", "cdc"]) as cdc:
    bronze = ShortCircuitOperator(task_id="cdc_to_bronze", python_callable=changed, op_args=["bronze"])
    silver = PythonOperator(task_id="bronze_to_silver", python_callable=call, op_args=["silver"])
    contract = PythonOperator(task_id="contract_check", python_callable=call, op_args=["contract"])
    gold = PythonOperator(task_id="silver_to_gold", python_callable=call, op_args=["gold"])
    publish = PythonOperator(task_id="publish", python_callable=call, op_args=["publish"])
    bronze >> silver >> contract >> gold >> publish

with DAG("documents_qdrant", schedule="*/10 * * * *", start_date=datetime(2026, 1, 1), catchup=False,
         max_active_runs=1, default_args=DEFAULTS, dagrun_timeout=timedelta(minutes=10),
         tags=["day28", "documents"]) as docs:
    d_bronze = ShortCircuitOperator(task_id="docs_bronze", python_callable=changed, op_args=["docs_bronze"])
    d_silver = PythonOperator(task_id="docs_silver", python_callable=call, op_args=["docs_silver"])
    d_contract = PythonOperator(task_id="docs_contract", python_callable=call, op_args=["docs_contract"])
    d_embed = PythonOperator(task_id="docs_embed", python_callable=call, op_args=["docs_embed"])
    d_bronze >> d_silver >> d_contract >> d_embed
