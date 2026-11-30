"""Capture browser screenshots of the running Airflow and Kafdrop UIs, and render
command-line evidence (e.g. `docker compose ps`) as a readable image.

Usage:
  python scripts/capture_ui_evidence.py airflow  <out_dir>          (needs AIRFLOW_ADMIN_PASSWORD)
  python scripts/capture_ui_evidence.py kafdrop  <out_dir>
  python scripts/capture_ui_evidence.py terminal <out_dir> <text_file> <png_name> "<title>"
"""
import html
import os
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

AIRFLOW = os.getenv("AIRFLOW_URL", "http://localhost:8080")
KAFDROP = os.getenv("KAFDROP_URL", "http://localhost:9000")
DAG_ID = "olist_delivery_etl"
RUN_ID = os.getenv("AIRFLOW_RUN_ID", "manual__portfolio_evidence")
TOPIC = "olist-order-events"


def airflow(page, out):
    page.goto(f"{AIRFLOW}/login/", wait_until="networkidle")
    page.fill("input#username", "admin")
    page.fill("input#password", os.environ["AIRFLOW_ADMIN_PASSWORD"])
    with page.expect_navigation(wait_until="networkidle"):
        page.click("input[type=submit], button[type=submit]")
    if "/login" in page.url:
        raise SystemExit("Airflow login failed – check AIRFLOW_ADMIN_PASSWORD")

    page.goto(f"{AIRFLOW}/home", wait_until="networkidle")
    page.wait_for_timeout(1500)
    page.screenshot(path=str(out / "airflow_dag_list.png"))

    page.goto(f"{AIRFLOW}/dags/{DAG_ID}/grid?dag_run_id={RUN_ID}", wait_until="networkidle")
    page.wait_for_timeout(3000)
    page.screenshot(path=str(out / "airflow_grid_success.png"))

    page.goto(f"{AIRFLOW}/dags/{DAG_ID}/grid?dag_run_id={RUN_ID}&tab=graph", wait_until="networkidle")
    page.wait_for_timeout(3000)
    page.screenshot(path=str(out / "airflow_graph_success.png"))

    # task log of the load step for this run (shows rows loaded)
    page.goto(f"{AIRFLOW}/dags/{DAG_ID}/grid?dag_run_id={RUN_ID}&task_id=load&tab=logs", wait_until="networkidle")
    page.wait_for_timeout(3000)
    page.screenshot(path=str(out / "airflow_load_task_log.png"))


def kafdrop(page, out):
    page.goto(f"{KAFDROP}/", wait_until="networkidle")
    page.screenshot(path=str(out / "kafdrop_cluster_topics.png"), full_page=True)
    page.goto(f"{KAFDROP}/topic/{TOPIC}", wait_until="networkidle")
    page.screenshot(path=str(out / "kafdrop_topic_partitions.png"), full_page=True)
    page.goto(f"{KAFDROP}/topic/{TOPIC}/messages?partition=0&offset=0&count=8&keyFormat=DEFAULT&format=DEFAULT",
              wait_until="networkidle")
    page.screenshot(path=str(out / "kafdrop_messages.png"), full_page=True)
    page.goto(f"{KAFDROP}/consumer/delivery-monitor", wait_until="networkidle")
    page.screenshot(path=str(out / "kafdrop_consumer_group.png"), full_page=True)


def terminal(page, out, text_file, png_name, title):
    text = Path(text_file).read_text()
    page.set_content(f"""<html><body style="margin:0;background:#1e1e1e">
      <div style="font:13px/1.45 'DejaVu Sans Mono',monospace;color:#d4d4d4;padding:18px 22px;white-space:pre">
      <div style="color:#6a9955;margin-bottom:8px">{html.escape(title)}</div>{html.escape(text)}</div></body></html>""")
    page.screenshot(path=str(out / png_name), full_page=True)


if __name__ == "__main__":
    mode, out_dir = sys.argv[1], Path(sys.argv[2])
    out_dir.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        height = 200 if mode == "terminal" else 900          # terminal images shrink to fit their text
        page = browser.new_page(viewport={"width": 1500, "height": height})
        if mode == "airflow":
            airflow(page, out_dir)
        elif mode == "kafdrop":
            kafdrop(page, out_dir)
        else:
            terminal(page, out_dir, sys.argv[3], sys.argv[4], sys.argv[5])
        browser.close()
    print(f"{mode} evidence saved to {out_dir}")
