from __future__ import annotations

import csv
import json
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[1]
WEB_DIR = Path(__file__).resolve().parent / "web"
DEFAULT_DATA_DIR = ROOT / "data" / "tuna_forecast"


def _to_float(value: str, default: float = 0.0) -> float:
    try:
        return float(value)
    except Exception:
        return default


def load_forecast_data(data_dir: Path = DEFAULT_DATA_DIR) -> dict:
    dataset_path = data_dir / "tuna_environment_dataset.csv"
    features_path = data_dir / "selected_3d_features.json"
    forecast_path = data_dir / "tuna_yield_forecast.json"

    if not dataset_path.exists() or not features_path.exists() or not forecast_path.exists():
        return {
            "ready": False,
            "message": f"Forecast artifacts not found in {data_dir}. Run the Airflow DAG first.",
        }

    with dataset_path.open("r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    features = json.loads(features_path.read_text(encoding="utf-8")).get("features", [])
    forecast = json.loads(forecast_path.read_text(encoding="utf-8"))

    env_cols = ["nasa_t2m", "nasa_wind10m", "nasa_precip", "noaa_sst", "esa_chl_surface"]
    latest = rows[-1]
    summary = {c: _to_float(latest.get(c, "0")) for c in env_cols}

    recent = rows[-60:] if len(rows) > 60 else rows
    chart = {
        "dates": [r.get("date", datetime.utcnow().strftime("%Y-%m-%d")) for r in recent],
        "series": {col: [_to_float(r.get(col, "0")) for r in recent] for col in env_cols + ["tuna_yield"]},
    }

    return {
        "ready": True,
        "summary": summary,
        "selected_features": features,
        "forecast": {k: float(v) for k, v in forecast.items()},
        "records": len(rows),
        "latest_date": latest.get("date", ""),
        "chart": chart,
    }


class DashboardHandler(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/api/forecast":
            payload = json.dumps(load_forecast_data()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if parsed.path in ["/", "/index.html"]:
            file_path = WEB_DIR / "index.html"
            content_type = "text/html; charset=utf-8"
        elif parsed.path == "/styles.css":
            file_path = WEB_DIR / "styles.css"
            content_type = "text/css; charset=utf-8"
        elif parsed.path == "/app.js":
            file_path = WEB_DIR / "app.js"
            content_type = "application/javascript; charset=utf-8"
        else:
            self.send_error(404, "Not Found")
            return

        if not file_path.exists():
            self.send_error(404, "Not Found")
            return

        raw = file_path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def run(host: str = "0.0.0.0", port: int = 8090):
    server = ThreadingHTTPServer((host, port), DashboardHandler)
    print(f"Dashboard running at http://{host}:{port}")
    server.serve_forever()


if __name__ == "__main__":
    run()
