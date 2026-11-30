"""Capture Spark UI evidence (jobs list, job DAG, SQL plan) from a RUNNING Spark application.

Usage:  python capture_spark_ui.py <spark_ui_url> <output_dir> "<job description keyword>"
Called from the Task 2 notebook while its SparkSession is still active.
Requires: pip install playwright && playwright install chromium
"""
import json
import sys
import urllib.request
from pathlib import Path

from playwright.sync_api import sync_playwright


def get_json(url):
    with urllib.request.urlopen(url, timeout=30) as resp:
        return json.loads(resp.read().decode())


def main(ui, out_dir, keyword):
    ui = ui.rstrip("/")
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)

    app_id = get_json(f"{ui}/api/v1/applications")[0]["id"]
    jobs = get_json(f"{ui}/api/v1/applications/{app_id}/jobs")
    matching = [j for j in jobs if keyword.lower() in (j.get("description") or "").lower()]
    if not matching:
        raise SystemExit(f"No job description contains '{keyword}'")
    job = max(matching, key=lambda j: (len(j.get("stageIds", [])), j["jobId"]))

    sql_execs = get_json(f"{ui}/api/v1/applications/{app_id}/sql?details=false&length=1000")
    sql_match = [e for e in sql_execs if keyword.lower() in (e.get("description") or "").lower()]
    sql_exec = max(sql_match, key=lambda e: e["id"]) if sql_match else None

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1500, "height": 950}, device_scale_factor=1)

        page.goto(f"{ui}/jobs/", wait_until="networkidle")
        page.screenshot(path=str(out / "spark_ui_jobs.png"), full_page=False)

        page.goto(f"{ui}/jobs/job/?id={job['jobId']}", wait_until="networkidle")
        toggle = page.locator("span.expand-dag-viz, #job-dag-viz").first
        if toggle.count():
            toggle.click()
        page.wait_for_selector("svg g.cluster, #dag-viz-graph svg", timeout=15000)
        page.wait_for_timeout(1500)
        page.screenshot(path=str(out / "spark_ui_job_dag.png"), full_page=True)

        if sql_exec is not None:
            page.goto(f"{ui}/SQL/execution/?id={sql_exec['id']}", wait_until="networkidle")
            page.wait_for_timeout(2000)
            page.screenshot(path=str(out / "spark_ui_sql_plan.png"), full_page=True)
        browser.close()

    print(f"Captured Spark UI for app {app_id}: job {job['jobId']} "
          f"({len(job.get('stageIds', []))} stages, status {job['status']})"
          + (f", SQL execution {sql_exec['id']}" if sql_exec else ""))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else "")
