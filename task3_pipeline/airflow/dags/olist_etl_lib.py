"""Pure-Python ETL steps for the Olist delivery-KPI pipeline.

Kept separate from the DAG definition so the logic can be unit-tested without Airflow.
Each step reads/writes CSV files in a run-specific staging folder and returns small
metadata dictionaries (row counts, paths) that Airflow passes between tasks via XCom.
"""
from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

DATA_DIR = Path(os.getenv("OLIST_DATA_DIR", "/opt/airflow/data/olist"))

ORDER_COLS = ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
              "order_delivered_customer_date", "order_estimated_delivery_date"]
REVIEW_COLS = ["order_id", "review_score", "review_answer_timestamp"]
CUSTOMER_COLS = ["customer_id", "customer_state"]          # no customer_unique_id / zip / city needed
TARGET_TABLE = "delivery_kpi_daily_state"


def extract(staging: Path) -> dict:
    """E: read the three source CSVs, keep only the needed columns, validate structure."""
    staging.mkdir(parents=True, exist_ok=True)
    sources = {
        "orders": ("olist_orders_dataset.csv", ORDER_COLS),
        "reviews": ("olist_order_reviews_dataset.csv", REVIEW_COLS),
        "customers": ("olist_customers_dataset.csv", CUSTOMER_COLS),
    }
    counts = {}
    for name, (filename, cols) in sources.items():
        df = pd.read_csv(DATA_DIR / filename, usecols=cols, dtype=str)
        missing = set(cols) - set(df.columns)
        if missing or df.empty:
            raise ValueError(f"{filename}: missing columns {missing} or no rows")
        df.to_csv(staging / f"raw_{name}.csv", index=False)
        counts[name] = len(df)
    return {"staging": str(staging), "rows": counts}


def transform(staging: Path) -> dict:
    """T: clean, derive delivery metrics, de-duplicate reviews, aggregate per day and state."""
    ts_cols = ["order_purchase_timestamp", "order_delivered_customer_date", "order_estimated_delivery_date"]
    orders = pd.read_csv(staging / "raw_orders.csv", parse_dates=ts_cols)
    reviews = pd.read_csv(staging / "raw_reviews.csv", parse_dates=["review_answer_timestamp"])
    customers = pd.read_csv(staging / "raw_customers.csv", dtype=str)

    # 1. keep delivered orders with complete, logically ordered dates
    delivered = orders[(orders["order_status"] == "delivered")
                       & orders[ts_cols].notna().all(axis=1)].copy()
    delivered = delivered[delivered["order_delivered_customer_date"] >= delivered["order_purchase_timestamp"]]

    # 2. derived delivery metrics (calendar-day differences)
    purchase_day = delivered["order_purchase_timestamp"].dt.normalize()
    delivered_day = delivered["order_delivered_customer_date"].dt.normalize()
    promised_day = delivered["order_estimated_delivery_date"].dt.normalize()
    delivered["purchase_date"] = purchase_day.dt.date
    delivered["delivery_days"] = (delivered_day - purchase_day).dt.days
    delivered["is_late"] = (delivered_day > promised_day).astype(int)

    # 3. one review per order (latest answer wins), then enrich with customer state
    latest_reviews = (reviews.dropna(subset=["review_score"])
                      .sort_values("review_answer_timestamp")
                      .drop_duplicates("order_id", keep="last")[["order_id", "review_score"]])
    enriched = (delivered.merge(customers, on="customer_id", how="inner")
                         .merge(latest_reviews, on="order_id", how="left"))

    # 4. aggregate to the reporting grain: purchase_date x customer_state
    kpi = (enriched.groupby(["purchase_date", "customer_state"], as_index=False)
           .agg(orders=("order_id", "count"),
                late_orders=("is_late", "sum"),
                avg_delivery_days=("delivery_days", "mean"),
                avg_review_score=("review_score", "mean")))
    kpi["on_time_rate"] = 1 - kpi["late_orders"] / kpi["orders"]
    kpi = kpi.round({"avg_delivery_days": 2, "avg_review_score": 2, "on_time_rate": 4})

    out = staging / "kpi_daily_state.csv"
    kpi.to_csv(out, index=False)
    return {"path": str(out), "kpi_rows": int(len(kpi)), "orders_total": int(kpi["orders"].sum()),
            "late_total": int(kpi["late_orders"].sum()),
            "dropped_orders": int(len(orders) - len(delivered))}


CREATE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
    purchase_date      date        NOT NULL,
    customer_state     char(2)     NOT NULL,
    orders             integer     NOT NULL,
    late_orders        integer     NOT NULL,
    on_time_rate       numeric(5,4) NOT NULL,
    avg_delivery_days  numeric(6,2),
    avg_review_score   numeric(3,2),
    loaded_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (purchase_date, customer_state)
);
"""
COLUMNS = ["purchase_date", "customer_state", "orders", "late_orders", "on_time_rate",
           "avg_delivery_days", "avg_review_score"]


def load_rows(kpi_path: str) -> list[tuple]:
    """Rows ready for INSERT (NaN review averages become NULL)."""
    kpi = pd.read_csv(kpi_path)
    kpi = kpi[COLUMNS].astype(object).where(kpi[COLUMNS].notna(), None)
    return [tuple(r) for r in kpi.itertuples(index=False, name=None)]
