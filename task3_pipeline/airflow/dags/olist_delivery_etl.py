"""Airflow DAG: Olist delivery KPIs  (Extract -> Transform -> Load -> Validate)

Source : Olist public CSV files (mounted read-only at /opt/airflow/data/olist)
Target : PostgreSQL database `olist_dw`, table `delivery_kpi_daily_state`
Conn   : `olist_dw` supplied through the AIRFLOW_CONN_OLIST_DW environment variable (.env),
         so no credentials are stored in this file.
"""
from __future__ import annotations

import shutil
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

import olist_etl_lib as etl

STAGING_ROOT = Path("/tmp/olist_etl")


def _staging(context) -> Path:
    return STAGING_ROOT / context["run_id"].replace(":", "_").replace("+", "_")


def extract_task(**context):
    meta = etl.extract(_staging(context))
    print(f"Extracted rows: {meta['rows']}")
    return meta


def transform_task(**context):
    meta = etl.transform(_staging(context))
    print(f"Transformed: {meta['kpi_rows']} day x state rows covering {meta['orders_total']} delivered "
          f"orders ({meta['late_total']} late); {meta['dropped_orders']} non-delivered/invalid orders excluded")
    return meta


def load_task(**context):
    meta = context["ti"].xcom_pull(task_ids="transform")
    rows = etl.load_rows(meta["path"])
    hook = PostgresHook(postgres_conn_id="olist_dw")
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:                          # one transaction: create, replace, insert
            cur.execute(etl.CREATE_SQL)
            cur.execute(f"TRUNCATE {etl.TARGET_TABLE}")      # full refresh -> rerunning never duplicates rows
            from psycopg2.extras import execute_values
            execute_values(cur, f"INSERT INTO {etl.TARGET_TABLE} ({', '.join(etl.COLUMNS)}) VALUES %s",
                           rows, page_size=1000)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    print(f"Loaded {len(rows)} rows into olist_dw.{etl.TARGET_TABLE}")
    return len(rows)


def validate_task(**context):
    meta = context["ti"].xcom_pull(task_ids="transform")
    hook = PostgresHook(postgres_conn_id="olist_dw")
    n_rows, n_orders, n_late = hook.get_first(
        f"SELECT COUNT(*), SUM(orders), SUM(late_orders) FROM {etl.TARGET_TABLE}")
    print(f"Warehouse check: rows={n_rows}, orders={n_orders}, late={n_late}")
    if (n_rows, n_orders, n_late) != (meta["kpi_rows"], meta["orders_total"], meta["late_total"]):
        raise ValueError("Loaded table does not reconcile with the transform output")
    print(f"Reconciled OK. National on-time rate: {1 - n_late / n_orders:.2%}")
    shutil.rmtree(_staging(context), ignore_errors=True)    # tidy staging files after a good load


default_args = {"owner": "portfolio", "retries": 1, "retry_delay": timedelta(minutes=1)}

with DAG(
    dag_id="olist_delivery_etl",
    description="Olist CSV -> delivery KPIs per day and state -> PostgreSQL (olist_dw)",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["portfolio", "etl", "olist"],
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=extract_task)
    transform = PythonOperator(task_id="transform", python_callable=transform_task)
    load = PythonOperator(task_id="load", python_callable=load_task)
    validate = PythonOperator(task_id="validate", python_callable=validate_task)

    extract >> transform >> load >> validate
