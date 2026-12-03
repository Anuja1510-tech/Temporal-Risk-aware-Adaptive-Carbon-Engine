"""Local TRACE dashboard with historical artifact and user-run APIs."""
from __future__ import annotations

import csv
import io
import json
import logging
import sys
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from dashboard import workspace

WEB = Path(__file__).resolve().parent
RUN = ROOT / "results/phase6/full_real_20261111_run1"
VALIDATION = ROOT / "results/phase6/independent_validation"


def read_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def read_csv(path: Path, limit: int = 1000):
    try:
        with path.open(encoding="utf-8-sig", newline="") as stream:
            return list(csv.DictReader(stream))[:limit]
    except OSError:
        return []


def number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def payload():
    result = read_json(RUN / "final_evaluation.json")
    config = read_json(RUN / "phase6_run_configuration.json")
    independent = read_json(VALIDATION / "independent_validation.json")
    cross_check = read_json(VALIDATION / "cross_check_report.json")
    emissions = read_json(VALIDATION / "emissions_recalculation.json")
    event_summary = read_json(RUN / "event_run_summary.json")
    validation_summary = read_json(ROOT / "results/validation/validation_summary.json")
    forecast_summary = read_json(ROOT / "results/forecasting/forecast_evaluation_summary.json")
    forecast_accuracy = read_csv(ROOT / "results/forecasting/forecast_accuracy_by_horizon.csv")
    forecast_coverage = read_csv(ROOT / "results/forecasting/forecast_coverage.csv", 2)
    uncertainty = read_csv(ROOT / "results/forecasting/uncertainty_metrics.csv", 4)
    carbon = read_csv(ROOT / "data/raw/carbon/india_west_carbon_intensity.csv", 1000)
    forecasts = read_csv(ROOT / "results/forecasting/rolling_seasonal_naive_forecasts.csv", 1000)
    intensities = [number(row.get("carbonIntensity")) for row in carbon]
    intensities = [value for value in intensities if value is not None]
    carbon_summary = ({"count": len(intensities), "min": min(intensities), "max": max(intensities),
                       "mean": sum(intensities) / len(intensities), "latest": intensities[-1],
                       "start": carbon[0].get("datetime"), "end": carbon[-1].get("datetime")} if intensities else None)
    return {"available": result is not None, "result": result, "config": config,
            "event_summary": event_summary, "independent": independent,
            "cross_check": cross_check, "emissions_recalculation": emissions,
            "validation_summary": validation_summary, "forecast_summary": forecast_summary,
            "forecast_accuracy": forecast_accuracy, "forecast_coverage": forecast_coverage,
            "uncertainty": uncertainty, "carbon_summary": carbon_summary,
            "carbon": carbon, "forecasts": forecasts,
            "artifact": "results/phase6/full_real_20261111_run1/final_evaluation.json"}


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(WEB), **kwargs)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)
        workspace_id = query.get("workspace_id", [""])[0]
        try:
            if path == "/api/workloads":
                self._json({"workspace_id": workspace_id, "tasks": workspace.get_workload(workspace_id)})
                return
            if path == "/api/carbon-data":
                self._json({"workspace_id": workspace_id, "records": workspace.carbon_records(workspace_id)})
                return
            if path in ("/api/scheduler/results", "/api/scheduler/gantt", "/api/analytics", "/api/validation"):
                result = workspace.latest_result(workspace_id)
                if path == "/api/scheduler/gantt":
                    schedules = result["schedules"]
                    value = {name: [self._gantt_row(row, result["carbon_start"]) for row in rows] for name, rows in schedules.items()}
                elif path == "/api/analytics":
                    value = {"run_id": result["run_id"], "analytics": result["analytics"], "comparison": result["comparison"]}
                elif path == "/api/validation":
                    value = {"run_id": result["run_id"], "validation": result["validation"]}
                else:
                    value = result
                self._json(value)
                return
            if path == "/api/scheduler/export":
                result = workspace.latest_result(workspace_id)
                output = io.StringIO(newline="")
                rows = result["schedules"].get("trace", [])
                fields = list(rows[0].keys()) if rows else []
                writer = csv.DictWriter(output, fieldnames=fields)
                if fields:
                    writer.writeheader()
                    writer.writerows(rows)
                body = output.getvalue().encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/csv; charset=utf-8")
                self.send_header("Content-Disposition", 'attachment; filename="trace_schedule.csv"')
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
        except workspace.WorkspaceError as exc:
            self._json({"error": str(exc)}, status=400)
            return
        if path in ("/api/dashboard", "/api/health"):
            dashboard = payload()
            response = dashboard if path == "/api/dashboard" else {
                "ok": dashboard["available"],
                "validation_passed": bool(dashboard.get("independent", {}).get("completed")),
                "forecast_artifacts_available": bool(dashboard.get("forecast_summary")),
                "carbon_observations": (dashboard.get("carbon_summary") or {}).get("count", 0),
            }
            body = json.dumps(response).encode("utf-8")
            self.send_response(200 if dashboard["available"] else 503)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if urlparse(self.path).path == "/":
            self.path = "/index.html"
        super().do_GET()

    def do_POST(self):
        try:
            body = self._body()
            path = urlparse(self.path).path
            if path == "/api/workloads/inspect":
                self._json(workspace.inspect_file(body.get("filename", ""), body.get("content_base64", ""), workspace.WORKLOAD_ALIASES))
                return
            if path == "/api/workloads/upload":
                tasks, errors = workspace.parse_workload_file(body.get("filename", ""), body.get("content_base64", ""), body.get("mapping"))
                workspace_id = workspace.create_workspace(tasks, errors)
                self._json({"workspace_id": workspace_id, "valid_count": len(tasks), "invalid_count": len(errors), "tasks": tasks[:100], "errors": errors, "columns": list(tasks[0])})
                return
            if path == "/api/workloads/manual":
                workspace_id = body.get("workspace_id")
                records = body.get("tasks", [])
                normalized, errors = workspace.normalize_workload_records(records)
                if workspace_id:
                    workspace.save_workload(workspace_id, normalized, errors)
                else:
                    workspace_id = workspace.create_workspace(normalized, errors)
                self._json({"workspace_id": workspace_id, "valid_count": len(normalized), "invalid_count": len(errors), "tasks": normalized, "errors": errors})
                return
            if path == "/api/carbon-data/upload":
                records, errors = workspace.parse_carbon_file(body.get("filename", ""), body.get("content_base64", ""), body.get("mapping"), body.get("unit", "gCO2e/kWh"))
                if errors:
                    self._json({"error": "Carbon file validation failed", "errors": errors, "valid_count": len(records)}, status=400)
                    return
                workspace.save_carbon(body.get("workspace_id", ""), records)
                future = sum(row.get("record_type") == "future_scenario" for row in records)
                self._json({"workspace_id": body["workspace_id"], "record_count": len(records), "future_scenario_records": future, "historical_observations": len(records) - future, "unit": "gCO2e/kWh", "records": records[:100]})
                return
            if path == "/api/carbon-data/inspect":
                self._json(workspace.inspect_file(body.get("filename", ""), body.get("content_base64", ""), workspace.CARBON_ALIASES))
                return
            if path == "/api/scheduler/run":
                self._json(workspace.run_workspace(body.get("workspace_id", ""), body.get("config", {})))
                return
            self._json({"error": "Unknown API route"}, status=404)
        except workspace.WorkspaceError as exc:
            self._json({"error": str(exc)}, status=400)
        except (ValueError, TypeError, KeyError) as exc:
            self._json({"error": str(exc)}, status=400)
        except Exception:
            logging.exception("TRACE dashboard request failed")
            self._json({"error": "TRACE could not complete the request; check input data and server logs"}, status=500)

    def do_DELETE(self):
        path = urlparse(self.path).path
        query = parse_qs(urlparse(self.path).query)
        workspace_id = query.get("workspace_id", [""])[0]
        try:
            if path == "/api/workloads":
                workspace.reset_workspace(workspace_id)
                self._json({"workspace_id": workspace_id, "deleted": True})
                return
        except workspace.WorkspaceError as exc:
            self._json({"error": str(exc)}, status=400)
            return
        self._json({"error": "Unknown API route"}, status=404)

    def _body(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError as exc:
            raise workspace.WorkspaceError("Invalid request size") from exc
        if length <= 0 or length > workspace.MAX_UPLOAD_BYTES * 2:
            raise workspace.WorkspaceError("Request body must be between 1 byte and 20 MB")
        try:
            value = json.loads(self.rfile.read(length).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise workspace.WorkspaceError("Request body must be valid JSON") from exc
        if not isinstance(value, dict):
            raise workspace.WorkspaceError("Request body must be a JSON object")
        return value

    def _json(self, value, status=200):
        body = json.dumps(value, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    @staticmethod
    def _gantt_row(row, carbon_start):
        import pandas as pd
        start = pd.Timestamp(carbon_start)
        row = dict(row)
        if row.get("scheduled_start_time") not in (None, ""):
            row["scheduled_start_utc"] = (start + pd.Timedelta(seconds=float(row["scheduled_start_time"]))).isoformat()
            row["scheduled_end_utc"] = (start + pd.Timedelta(seconds=float(row["scheduled_end_time"]))).isoformat()
        return row


if __name__ == "__main__":
    print("TRACE dashboard: http://127.0.0.1:8000")
    ThreadingHTTPServer(("127.0.0.1", 8000), Handler).serve_forever()
