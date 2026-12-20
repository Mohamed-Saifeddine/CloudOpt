#!/usr/bin/env python3
"""Capture the screenshots of the project report (reports/screenshots/*.png) with Playwright.

    python scripts/capture_screenshots.py                 # every page whose service answers
    python scripts/capture_screenshots.py grafana_live    # only some

Needs ``pip install playwright && playwright install chromium`` on the host, and the stack
running. Credentials come from .env (GRAFANA_ADMIN_*, SUPERSET_ADMIN_*, AIRFLOW_ADMIN_*).
A service that does not answer is skipped with a message.
"""

from __future__ import annotations

import os
import sys
import urllib.request
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "reports/screenshots"


def env() -> dict[str, str]:
    values = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip()
    return {**values, **os.environ}


E = env()
GRAFANA = f"http://localhost:{E.get('GRAFANA_PORT', '3000')}"
SUPERSET = f"http://localhost:{E.get('SUPERSET_PORT', '8088')}"
MLFLOW = f"http://localhost:{E.get('MLFLOW_HOST_PORT', '5001')}"
AIRFLOW = f"http://localhost:{E.get('AIRFLOW_PORT', '8080')}"
KAFKA_UI = f"http://localhost:{E.get('KAFKA_UI_PORT', '8085')}"
GX_DOCS = ROOT / "gx/uncommitted/data_docs/local_site/index.html"


def up(url: str) -> bool:
    try:
        urllib.request.urlopen(url, timeout=5)
        return True
    except Exception as error:  # noqa: BLE001
        return "HTTP Error" in str(error)  # a 401/302 still means the service answers


def grafana(page, uid: str, query: str = "") -> None:
    page.goto(f"{GRAFANA}/login", wait_until="domcontentloaded")
    page.get_by_placeholder("email or username").fill(E.get("GRAFANA_ADMIN_USER", "admin"))
    page.get_by_placeholder("password").fill(E.get("GRAFANA_ADMIN_PASSWORD", "admin"))
    page.get_by_role("button", name="Log in").click()
    page.wait_for_url(lambda url: "/login" not in url, timeout=20000)
    page.wait_for_timeout(2000)
    page.goto(f"{GRAFANA}/d/{uid}?kiosk&{query}", wait_until="domcontentloaded")
    page.wait_for_load_state("networkidle")
    page.wait_for_timeout(8000)


def superset(page) -> None:
    page.goto(f"{SUPERSET}/login/")
    page.fill("input#username", E.get("SUPERSET_ADMIN_USER", "admin"))
    page.fill("input#password", E.get("SUPERSET_ADMIN_PASSWORD", "admin"))
    page.keyboard.press("Enter")
    page.wait_for_load_state("networkidle")
    page.goto(f"{SUPERSET}/superset/dashboard/cloudopt-gold/?standalone=1")
    page.wait_for_load_state("networkidle")
    page.wait_for_timeout(15000)


def airflow(page) -> None:
    page.goto(f"{AIRFLOW}/auth/login/", wait_until="domcontentloaded")
    page.fill("input#username", E.get("AIRFLOW_ADMIN_USER", "admin"))
    page.fill("input#password", E.get("AIRFLOW_ADMIN_PASSWORD", "admin"))
    page.keyboard.press("Enter")
    page.wait_for_url(lambda url: "/auth/login" not in url, timeout=20000)
    page.wait_for_timeout(3000)
    page.goto(f"{AIRFLOW}/dags/cloudopt_pipeline", wait_until="domcontentloaded")
    page.wait_for_timeout(6000)
    # Grid view: every task of the recent runs with its state, readable in one screenshot.
    page.keyboard.press("g")
    page.wait_for_timeout(1000)
    grid = page.get_by_label("Show Grid", exact=False)
    if grid.count():
        grid.first.click()
    page.mouse.move(5, 900)
    page.wait_for_timeout(5000)


SHOTS = {
    "grafana_gold": (GRAFANA, lambda p: grafana(p, "cloudopt-gold"), (1600, 1300)),
    "grafana_live": (GRAFANA, lambda p: grafana(p, "cloudopt-live"), (1600, 1500)),
    "grafana_live_perf": (GRAFANA, lambda p: (grafana(p, "cloudopt-live"), p.mouse.wheel(0, 2400), p.wait_for_timeout(6000)), (1600, 1100)),
    "superset_gold": (SUPERSET, superset, (1600, 1400)),
    "mlflow_runs": (MLFLOW, lambda p: (p.goto(f"{MLFLOW}/#/experiments/1/runs?workflowType=machine_learning&startTime=ALL&lifecycleFilter=Active"),
                                       p.wait_for_timeout(6000)), (1700, 1000)),
    "mlflow_model": (MLFLOW, lambda p: (p.goto(f"{MLFLOW}/#/models/cloudopt-cpu-overload?workflowType=machine_learning"),
                                        p.wait_for_timeout(5000)), (1600, 800)),
    "airflow_graph": (AIRFLOW, airflow, (1700, 1000)),
    "kafka_ui": (KAFKA_UI, lambda p: (p.goto(f"{KAFKA_UI}/ui/clusters/cloudopt/all-topics"),
                                      p.wait_for_timeout(5000)), (1600, 800)),
    "gx_data_docs": (None, lambda p: (p.goto(GX_DOCS.as_uri()), p.wait_for_timeout(2000)), (1500, 900)),
}


# Parts of the page kept in the screenshot (CSS pixels).
CLIPS = {"airflow_graph": {"x": 80, "y": 0, "width": 1110, "height": 470}}


def main() -> int:
    wanted = sys.argv[1:] or list(SHOTS)
    OUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        for name in wanted:
            base, action, (width, height) = SHOTS[name]
            if base and not up(base):
                print(f"skip {name}: {base} does not answer")
                continue
            if base is None and not GX_DOCS.exists():
                print(f"skip {name}: {GX_DOCS} missing")
                continue
            credentials = ({"username": E.get("GRAFANA_ADMIN_USER", "admin"),
                            "password": E.get("GRAFANA_ADMIN_PASSWORD", "admin")} if base == GRAFANA else None)
            context = browser.new_context(viewport={"width": width, "height": height}, device_scale_factor=2,
                                          http_credentials=credentials)
            page = context.new_page()
            try:
                action(page)
                if base == MLFLOW:
                    close = page.get_by_role("button", name="Close")
                    if close.count():
                        close.last.click()
                        page.wait_for_timeout(1500)
                clip = CLIPS.get(name)
                page.screenshot(path=str(OUT / f"{name}.png"), full_page=False, clip=clip)
                print(f"saved reports/screenshots/{name}.png")
            except Exception as error:  # noqa: BLE001
                print(f"failed {name}: {error}")
            context.close()
        browser.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
