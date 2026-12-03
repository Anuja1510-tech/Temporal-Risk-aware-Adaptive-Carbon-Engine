"""Run-scoped user data and TRACE scheduling workflow for the dashboard."""
from __future__ import annotations

import base64
import csv
import io
import json
import math
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src.data.energy_model import estimate_energy_kwh
from src.data.task_identity import task_id_for_source_row
from src.evaluation.scheduler_metrics import calculate_schedule_emissions
from src.scheduler.event_engine import EventSchedulerConfig, run_event_simulation
from src.scheduler.constraints import validate_schedule_capacity

ROOT = Path(__file__).resolve().parents[1]
STORE = ROOT / "results" / "dashboard_user_data"
MAX_UPLOAD_BYTES = 10 * 1024 * 1024
MAX_TASKS = 20_000
UNIT_TO_G_PER_KWH = {
    "gco2e/kwh": 1.0,
    "kgco2e/mwh": 1.0,
    "kgco2e/kwh": 1000.0,
    "lbco2e/mwh": 0.45359237,
}

WORKLOAD_ALIASES = {
    "task_id": ("task_id", "id", "job_id"),
    "task_name": ("task_name", "name", "task", "job_name"),
    "arrival_time": ("arrival_time", "arrival", "earliest_start", "start_time", "release_time"),
    "duration_seconds": ("duration_seconds", "duration", "runtime_seconds"),
    "deadline": ("deadline", "deadline_time", "due_time"),
    "energy_kwh": ("energy_kwh", "energy", "energy_consumption_kwh"),
    "priority": ("priority",),
    "cpu_cores": ("cpu_cores", "cpu", "cpu_requirement"),
    "gpu_requirement": ("gpu_requirement", "gpu", "gpu_count"),
    "memory_requirement": ("memory_requirement", "memory_gb", "memory"),
    "resource_id": ("resource_id", "resource", "resource_name"),
    "dependencies": ("dependencies", "depends_on"),
    "max_delay_seconds": ("max_delay_seconds", "max_delay"),
    "original_start": ("original_start", "original_scheduled_start"),
    "original_end": ("original_end", "original_scheduled_end"),
    "status": ("status", "execution_status"),
}
CARBON_ALIASES = {
    "timestamp": ("timestamp", "datetime", "timestamp_utc", "time"),
    "carbon_intensity": ("carbon_intensity", "carbonintensity", "intensity", "gco2e_per_kwh"),
    "lower_bound": ("lower_bound", "lower", "carbon_intensity_lower"),
    "upper_bound": ("upper_bound", "upper", "carbon_intensity_upper"),
}


class WorkspaceError(ValueError):
    pass


def _folder(workspace_id: str) -> Path:
    if not re.fullmatch(r"[0-9a-f]{32}", str(workspace_id)):
        raise WorkspaceError("Invalid workspace id")
    return STORE / workspace_id


def _safe_filename(value: str) -> str:
    name = Path(str(value)).name
    name = re.sub(r"[^A-Za-z0-9._-]", "_", name).strip("._")
    if not name or len(name) > 120:
        raise WorkspaceError("Invalid file name")
    return name


def _read_table(filename: str, content_base64: str) -> pd.DataFrame:
    safe = _safe_filename(filename)
    try:
        raw = base64.b64decode(content_base64, validate=True)
    except (ValueError, TypeError) as exc:
        raise WorkspaceError("File content must be valid base64") from exc
    if not raw or len(raw) > MAX_UPLOAD_BYTES:
        raise WorkspaceError("File must be between 1 byte and 10 MB")
    suffix = Path(safe).suffix.lower()
    try:
        if suffix == ".csv":
            frame = pd.read_csv(io.BytesIO(raw))
        elif suffix in (".xlsx", ".xls"):
            frame = pd.read_excel(io.BytesIO(raw))
        else:
            raise WorkspaceError("Only CSV, XLSX, and XLS files are supported")
    except ImportError as exc:
        raise WorkspaceError("Excel support is unavailable; install openpyxl for XLSX or xlrd for XLS") from exc
    except Exception as exc:
        raise WorkspaceError(f"Could not read the uploaded table: {exc}") from exc
    if len(frame) > MAX_TASKS and "workload" in safe.lower():
        raise WorkspaceError(f"A dashboard run supports at most {MAX_TASKS:,} tasks")
    if frame.empty:
        raise WorkspaceError("The uploaded file has no records")
    return frame


def _mapping(columns: list[str], requested: dict | None, aliases: dict) -> dict[str, str]:
    requested = requested or {}
    normalized = {str(column).strip().lower().replace(" ", "_"): str(column) for column in columns}
    result = {}
    for field, variants in aliases.items():
        chosen = requested.get(field)
        if chosen not in (None, ""):
            if chosen not in columns:
                raise WorkspaceError(f"Mapped column for {field} was not found")
            result[field] = chosen
            continue
        found = next((normalized[name] for name in variants if name in normalized), None)
        if found:
            result[field] = found
    return result


def _timestamp(value, field: str) -> pd.Timestamp:
    parsed = pd.to_datetime(value, utc=True, errors="coerce")
    if pd.isna(parsed):
        raise WorkspaceError(f"{field} must be a valid timestamp")
    return parsed


def _number(value, field: str, *, positive=False, nonnegative=False) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise WorkspaceError(f"{field} must be numeric") from exc
    if not math.isfinite(result) or (positive and result <= 0) or (nonnegative and result < 0):
        qualifier = "positive" if positive else "non-negative"
        raise WorkspaceError(f"{field} must be finite and {qualifier}")
    return result


def normalize_workload_records(records: list[dict], *, mapping: dict | None = None) -> tuple[list[dict], list[dict]]:
    if not isinstance(records, list) or not records:
        raise WorkspaceError("Provide at least one task")
    if len(records) > MAX_TASKS:
        raise WorkspaceError(f"A dashboard run supports at most {MAX_TASKS:,} tasks")
    columns = list(dict.fromkeys(key for record in records for key in record))
    mapped = _mapping(columns, mapping, WORKLOAD_ALIASES)
    required = ("task_id", "task_name", "arrival_time", "duration_seconds", "deadline", "energy_kwh")
    missing = [field for field in required if field not in mapped]
    if missing:
        raise WorkspaceError(f"Missing required task fields: {', '.join(missing)}")
    valid, errors, seen = [], [], set()
    for row_number, record in enumerate(records, 2):
        try:
            item = {field: record[column] for field, column in mapped.items()}
            task_id = str(item["task_id"]).strip()
            task_name = str(item["task_name"]).strip()
            if not task_id or len(task_id) > 120 or not task_name:
                raise WorkspaceError("Task ID and task name are required")
            if task_id in seen:
                raise WorkspaceError(f"Duplicate task ID: {task_id}")
            seen.add(task_id)
            arrival = _timestamp(item["arrival_time"], "arrival_time")
            deadline = _timestamp(item["deadline"], "deadline")
            duration = _number(item["duration_seconds"], "duration_seconds", positive=True)
            energy = _number(item["energy_kwh"], "energy_kwh", nonnegative=True)
            if deadline < arrival + pd.Timedelta(seconds=duration):
                raise WorkspaceError("Deadline must be at or after arrival plus task duration")
            task = {
                "task_id": task_id, "task_name": task_name,
                "arrival_time": arrival.isoformat(), "deadline": deadline.isoformat(),
                "duration_seconds": duration, "energy_kwh": energy,
            }
            for optional in ("priority", "cpu_cores", "gpu_requirement", "memory_requirement", "resource_id", "dependencies", "max_delay_seconds", "status", "original_start", "original_end"):
                value = item.get(optional, record.get(optional))
                if value is not None and not pd.isna(value) and value != "":
                    task[optional] = value
            if "cpu_cores" in task:
                task["cpu_cores"] = _number(task["cpu_cores"], "cpu_cores", positive=True)
            if "max_delay_seconds" in task:
                task["max_delay_seconds"] = _number(task["max_delay_seconds"], "max_delay_seconds", nonnegative=True)
            task["cpu_cores_defaulted"] = "cpu_cores" not in task
            task["cpu_cores"] = task.get("cpu_cores", 1.0)
            task["dependencies"] = task.get("dependencies", "")
            valid.append(task)
        except WorkspaceError as exc:
            errors.append({"row": row_number, "task_id": str(record.get(mapped.get("task_id", "task_id"), "")), "error": str(exc)})
    if not valid:
        raise WorkspaceError("No valid workload records were found; " + "; ".join(error["error"] for error in errors[:3]))
    return valid, errors


def parse_workload_file(filename: str, content_base64: str, mapping: dict | None = None):
    frame = _read_table(filename, content_base64)
    mapped = _mapping(list(frame.columns), mapping, WORKLOAD_ALIASES)
    required = ("task_id", "task_name", "arrival_time", "duration_seconds", "deadline", "energy_kwh")
    missing = [field for field in required if field not in mapped]
    if missing:
        raise WorkspaceError(f"Missing required task columns: {', '.join(missing)}; available columns: {', '.join(map(str, frame.columns))}")
    return normalize_workload_records(frame.to_dict(orient="records"), mapping=mapped)


def inspect_file(filename: str, content_base64: str, aliases: dict) -> dict:
    frame = _read_table(filename, content_base64)
    columns = [str(column) for column in frame.columns]
    return {"columns": columns, "auto_mapping": _mapping(list(frame.columns), None, aliases), "row_count": len(frame)}


def normalize_carbon_records(records: list[dict], *, mapping: dict | None = None, unit: str = "gCO2e/kWh"):
    if not records:
        raise WorkspaceError("Provide at least one carbon record")
    columns = list(dict.fromkeys(key for record in records for key in record))
    mapped = _mapping(columns, mapping, CARBON_ALIASES)
    if any(field not in mapped for field in ("timestamp", "carbon_intensity")):
        raise WorkspaceError("Carbon data requires timestamp and carbon intensity columns")
    unit_key = unit.lower().replace(" ", "")
    if unit_key not in UNIT_TO_G_PER_KWH:
        raise WorkspaceError("Unsupported carbon unit")
    data, errors, seen = [], [], set()
    now = pd.Timestamp.now(tz="UTC")
    for row_number, row in enumerate(records, 2):
        try:
            timestamp = _timestamp(row[mapped["timestamp"]], "timestamp")
            intensity = _number(row[mapped["carbon_intensity"]], "carbon_intensity", nonnegative=True) * UNIT_TO_G_PER_KWH[unit_key]
            key = timestamp.isoformat()
            if key in seen:
                raise WorkspaceError("Duplicate carbon timestamp")
            seen.add(key)
            record = {"timestamp": key, "carbon_intensity": intensity,
                      "record_type": "future_scenario" if timestamp > now else "historical_observation"}
            for bound in ("lower_bound", "upper_bound"):
                column = mapped.get(bound)
                if column and row.get(column) not in (None, "") and not pd.isna(row.get(column)):
                    record[bound] = _number(row[column], bound, nonnegative=True) * UNIT_TO_G_PER_KWH[unit_key]
            low = record.get("lower_bound", intensity)
            high = record.get("upper_bound", intensity)
            if not low <= intensity <= high:
                raise WorkspaceError("Carbon bounds must contain the supplied intensity")
            record["lower_bound"], record["upper_bound"] = low, high
            data.append(record)
        except WorkspaceError as exc:
            errors.append({"row": row_number, "error": str(exc)})
    stamps = pd.to_datetime([row["timestamp"] for row in data], utc=True)
    if len(stamps) > 1 and (stamps.to_series().diff().dropna() <= pd.Timedelta(0)).any():
        errors.append({"row": None, "error": "Carbon input rows must be in chronological order"})
    if len(stamps) > 1 and not (stamps.to_series().diff().dropna() == pd.Timedelta(hours=1)).all():
        errors.append({"row": None, "error": "Carbon timestamps must form a continuous hourly series"})
    data.sort(key=lambda row: row["timestamp"])
    return data, errors


def parse_carbon_file(filename: str, content_base64: str, mapping=None, unit="gCO2e/kWh"):
    frame = _read_table(filename, content_base64)
    return normalize_carbon_records(frame.to_dict(orient="records"), mapping=mapping, unit=unit)


def create_workspace(workload: list[dict], workload_errors=None) -> str:
    workspace_id = uuid.uuid4().hex
    folder = _folder(workspace_id)
    folder.mkdir(parents=True, exist_ok=False)
    (folder / "workload.json").write_text(json.dumps(workload, indent=2), encoding="utf-8")
    (folder / "workload_errors.json").write_text(json.dumps(workload_errors or [], indent=2), encoding="utf-8")
    return workspace_id


def get_workload(workspace_id: str) -> list[dict]:
    path = _folder(workspace_id) / "workload.json"
    if not path.is_file():
        raise WorkspaceError("Workload workspace was not found")
    return json.loads(path.read_text(encoding="utf-8"))


def save_workload(workspace_id: str, workload: list[dict], errors=None):
    folder = _folder(workspace_id)
    if not folder.is_dir():
        raise WorkspaceError("Workload workspace was not found")
    (folder / "workload.json").write_text(json.dumps(workload, indent=2), encoding="utf-8")
    (folder / "workload_errors.json").write_text(json.dumps(errors or [], indent=2), encoding="utf-8")


def save_carbon(workspace_id: str, carbon: list[dict], errors=None):
    folder = _folder(workspace_id)
    if not folder.is_dir():
        raise WorkspaceError("Workload workspace was not found")
    (folder / "carbon.json").write_text(json.dumps(carbon, indent=2), encoding="utf-8")
    (folder / "carbon_errors.json").write_text(json.dumps(errors or [], indent=2), encoding="utf-8")


def reset_workspace(workspace_id: str):
    folder = _folder(workspace_id)
    if not folder.is_dir():
        raise WorkspaceError("Workload workspace was not found")
    save_workload(workspace_id, [])
    for name in ("carbon.json", "carbon_errors.json", "latest_run.txt"):
        (folder / name).unlink(missing_ok=True)


def carbon_records(workspace_id: str) -> list[dict]:
    path = _folder(workspace_id) / "carbon.json"
    if not path.is_file():
        raise WorkspaceError("Upload carbon data or select the TRACE historical forecast mode")
    return json.loads(path.read_text(encoding="utf-8"))


def _make_scenario_forecasts(carbon: pd.DataFrame, path: Path, future_mask):
    records = []
    times = carbon["timestamp"]
    for hour in range(len(carbon)):
        origin_index = hour - 1
        if origin_index < 0:
            continue
        for lead in range(1, 5):
            target = origin_index + lead
            if target >= len(carbon):
                break
            # Historical observations remain observations. Only values the
            # user supplied for future intervals can become a scenario.
            if not bool(future_mask.iloc[target]):
                continue
            value = float(carbon.iloc[target]["carbon_intensity"])
            lower = float(carbon.iloc[target].get("lower_bound", value))
            upper = float(carbon.iloc[target].get("upper_bound", value))
            records.append({
                "forecast_origin_utc": times.iloc[origin_index].isoformat(),
                "timestamp_utc": times.iloc[target].isoformat(),
                "simulation_hour": target,
                "horizon_hours": lead,
                "predicted_carbon_intensity": value,
                "lower_bound": lower,
                "upper_bound": upper,
            })
    if not records:
        raise WorkspaceError("At least two hourly carbon records are needed to build a scenario forecast")
    pd.DataFrame(records).to_csv(path, index=False)


def run_workspace(workspace_id: str, config_payload: dict) -> dict:
    folder = _folder(workspace_id)
    workload = get_workload(workspace_id)
    if not workload:
        raise WorkspaceError("Add at least one task before running TRACE")
    active_statuses = {"started", "running", "committed", "in_progress", "in progress"}
    active_tasks = [task["task_id"] for task in workload if str(task.get("status", "")).strip().lower() in active_statuses]
    if active_tasks:
        raise WorkspaceError("The event engine can retain tasks it starts or commits during this run, but cannot import pre-started task state: " + ", ".join(active_tasks[:10]))
    mode = config_payload.get("carbon_mode", "uploaded_scenario")
    if mode == "trace_forecast":
        carbon_path = ROOT / "data/raw/carbon/india_west_carbon_intensity.csv"
        forecast_path = ROOT / "results/forecasting/rolling_seasonal_naive_forecasts.csv"
        if not carbon_path.is_file() or not forecast_path.is_file():
            raise WorkspaceError("TRACE historical carbon or rolling forecast artifacts are unavailable")
        from src.data.prepare_carbon import load_carbon
        carbon = load_carbon(carbon_path)
        forecast_source = forecast_path
        provenance = "TRACE IN-WE observed history and existing rolling Seasonal Naive replay"
    elif mode in ("uploaded_scenario", "combined"):
        values = carbon_records(workspace_id)
        carbon = pd.DataFrame(values)
        carbon["timestamp"] = pd.to_datetime(carbon["timestamp"], utc=True)
        for column in ("lower_bound", "upper_bound"):
            if column not in carbon:
                carbon[column] = carbon["carbon_intensity"]
            else:
                carbon[column] = carbon[column].fillna(carbon["carbon_intensity"])
        if ((carbon["lower_bound"] < 0) | (carbon["lower_bound"] > carbon["carbon_intensity"]) |
                (carbon["upper_bound"] < carbon["carbon_intensity"])).any():
            raise WorkspaceError("Carbon scenario bounds must be non-negative and contain the supplied intensity")
        now = pd.Timestamp.now(tz="UTC")
        if "record_type" in carbon:
            future_mask = carbon["record_type"].eq("future_scenario") & (carbon["timestamp"] > now)
        else:
            future_mask = carbon["timestamp"] > now
        if not future_mask.any():
            raise WorkspaceError("Uploaded data contains only historical observations. Add explicit future carbon-scenario values before scheduling.")
        has_history = bool((carbon["timestamp"] <= now).any())
        if mode == "combined" and not has_history:
            raise WorkspaceError("Combined mode requires both historical observations and future scenario records in the uploaded carbon file")
        future_values = carbon.loc[future_mask, "timestamp"]
        if len(future_values) > 1 and not (future_values.diff().dropna() == pd.Timedelta(hours=1)).all():
            raise WorkspaceError("Future carbon-scenario values must be continuous hourly records")
        scenario_path = folder / "scenario_forecasts.csv"
        _make_scenario_forecasts(carbon, scenario_path, future_mask.reset_index(drop=True))
        forecast_source = scenario_path
        uncertainty = "supplied uncertainty bounds" if (carbon.loc[future_mask, "upper_bound"] > carbon.loc[future_mask, "lower_bound"]).any() else "zero-width supplied intervals"
        provenance = ("Combined uploaded carbon series: historical rows are observations and future rows are user-supplied scenarios; "
                      f"{uncertainty} (not calibrated)" if mode == "combined" else
                      f"User-supplied future carbon scenario; {uncertainty} (not calibrated)")
    else:
        raise WorkspaceError("Combined mode is not enabled until a documented source-selection rule is chosen")

    carbon = carbon.sort_values("timestamp").reset_index(drop=True)
    if carbon["timestamp"].duplicated().any() or (carbon["carbon_intensity"] < 0).any():
        raise WorkspaceError("Carbon timestamps must be unique and intensity non-negative")
    start = carbon["timestamp"].iloc[0]
    rows = []
    for index, task in enumerate(workload):
        arrival = _timestamp(task["arrival_time"], "arrival_time")
        deadline = _timestamp(task["deadline"], "deadline")
        if mode in ("uploaded_scenario", "combined") and arrival <= pd.Timestamp.now(tz="UTC"):
            raise WorkspaceError(f"Task {task['task_id']} must arrive within the future scenario; historical carbon observations are not used as future forecasts")
        release_seconds = (arrival - start).total_seconds()
        deadline_seconds = (deadline - start).total_seconds()
        if release_seconds < 0:
            raise WorkspaceError(f"Task {task['task_id']} arrives before the carbon timeline")
        rows.append({
            "source_row": index,
            "task_id": task_id_for_source_row(index),
            "job_name": task["task_id"],
            "task_name": task["task_name"],
            "start_time": release_seconds,
            "duration_seconds": task["duration_seconds"],
            "cpu_cores": task.get("cpu_cores", 1),
            "energy_kwh": task["energy_kwh"],
            "deadline_seconds": deadline_seconds,
            "max_delay_seconds": task.get("max_delay_seconds", config_payload.get("max_delay_seconds", 3600)),
            "resource_id": task.get("resource_id", "CPU (single pool)"),
        })
    ordered = pd.DataFrame(rows).sort_values(["start_time", "task_id"]).reset_index(drop=True)
    resource_mode = config_payload.get("resource_mode", "single")
    default_capacity = float(config_payload.get("cpu_capacity", 8))
    if resource_mode == "single":
        resource_capacities = {"CPU (single pool)": default_capacity}
        ordered["resource_id"] = "CPU (single pool)"
    elif resource_mode == "multi":
        definitions = config_payload.get("resources", [])
        if isinstance(definitions, dict):
            definitions = [{"resource_id": key, "cpu_capacity": value} for key, value in definitions.items()]
        if not isinstance(definitions, list):
            raise WorkspaceError("Resources must be a JSON array or resource-to-capacity object")
        resource_capacities = {}
        for resource in definitions:
            if not isinstance(resource, dict):
                raise WorkspaceError("Each resource definition must be an object")
            resource_id = str(resource.get("resource_id", "")).strip()
            if not resource_id or len(resource_id) > 120 or resource_id in resource_capacities:
                raise WorkspaceError("Multi-resource mode requires unique, named resource IDs")
            resource_capacities[resource_id] = _number(resource.get("cpu_capacity"), f"CPU capacity for {resource_id}", positive=True)
        if not resource_capacities:
            raise WorkspaceError("Define at least one resource and CPU capacity")
        missing_assignments = [task["task_id"] for task in workload if not task.get("resource_id")]
        if missing_assignments:
            raise WorkspaceError("Assign every task to a resource ID in multi-resource mode")
        unknown = sorted({str(task.get("resource_id")) for task in workload} - set(resource_capacities))
        if unknown:
            raise WorkspaceError(f"Tasks reference resource IDs that are not configured: {', '.join(unknown)}")
        ordered["resource_id"] = ordered["job_name"].map({task["task_id"]: str(task["resource_id"]) for task in workload})
    else:
        raise WorkspaceError("resource_mode must be single or multi")
    output = folder / f"run-{uuid.uuid4().hex}"
    config = EventSchedulerConfig(
        cpu_capacity=default_capacity,
        max_delay_seconds=float(config_payload.get("max_delay_seconds", 3600)),
        forecast_horizon=int(config_payload.get("forecast_horizon", 4)),
        risk_weight=float(config_payload.get("risk_weight", 0.5)),
        power_per_core_watts=float(config_payload.get("power_per_core_watts", 10)),
    )
    config.validate()
    ledgers = {"fifo": [], "trace": []}
    resource_summaries = {}
    resource_run_labels = {}
    for resource_index, (resource_id, capacity) in enumerate(resource_capacities.items()):
        resource_tasks = ordered.loc[ordered["resource_id"] == resource_id].copy()
        if resource_tasks.empty:
            continue
        # The original event engine is reused per independent resource pool.
        # Internal identities are reassigned within each sorted resource input.
        resource_tasks["source_row"] = range(len(resource_tasks))
        resource_tasks["task_id"] = [task_id_for_source_row(index) for index in range(len(resource_tasks))]
        workload_path = folder / f"engine_workload_{resource_index}.csv"
        resource_tasks.to_csv(workload_path, index=False)
        resource_output = output / f"resource-{resource_index}"
        resource_config = EventSchedulerConfig(
            cpu_capacity=capacity,
            max_delay_seconds=config.max_delay_seconds,
            forecast_horizon=config.forecast_horizon,
            risk_weight=config.risk_weight,
            power_per_core_watts=config.power_per_core_watts,
        )
        raw_summary = run_event_simulation(
            workload_path, carbon, forecast_source, resource_output, resource_config,
            strategies=("fifo", "trace"), checkpoint_interval=2000,
        )
        resource_summaries[resource_id] = {
            "tasks_processed": raw_summary["tasks_processed"],
            "runtime_seconds": raw_summary["runtime_seconds"],
            "strategy_metrics": raw_summary["strategy_metrics"],
        }
        resource_run_labels[resource_id] = resource_output.name
        for strategy in ("fifo", "trace"):
            part = pd.read_csv(resource_output / f"{strategy}_schedule.csv").fillna("").to_dict(orient="records")
            for row in part:
                row["resource_id"] = resource_id
            ledgers[strategy].extend(part)
    task_order = {task["task_id"]: index for index, task in enumerate(workload)}
    for strategy in ledgers:
        ledgers[strategy].sort(key=lambda row: task_order.get(row["job_name"], len(task_order)))
    summary = {
        "completed": True,
        "tasks_processed": len(workload),
        "strategies": ["fifo", "trace"],
        "resource_mode": resource_mode,
        "resource_runs": resource_run_labels,
        "resources": resource_summaries,
    }
    workload_by_id = {task["task_id"]: task for task in workload}
    for strategy_rows in ledgers.values():
        for row in strategy_rows:
            external_id = str(row["job_name"])
            task = workload_by_id[external_id]
            row["task_id"] = external_id
            row["task_name"] = task["task_name"]
            row["deadline_time"] = task["deadline"]
            row["resource_id"] = str(task.get("resource_id", "CPU (single pool)")) if resource_mode == "multi" else "CPU (single pool)"

    # Independent row-level emissions reconciliation and constraint checks.
    validation = {}
    analytics = {}
    for strategy, rows_out in ledgers.items():
        scheduled = [row for row in rows_out if row["task_status"] == "executed"]
        recalculated = 0.0
        emissions_ok = True
        capacity_ok = True
        deadlines_ok = True
        arrivals_ok = True
        max_delay_ok = True
        for row in scheduled:
            start_time = float(row["scheduled_start_time"])
            duration = float(row["duration_seconds"])
            energy = float(row["energy_kwh"])
            task = workload_by_id[row["task_id"]]
            task_deadline = pd.Timestamp(task["deadline"])
            finish = start + pd.Timedelta(seconds=start_time + duration)
            task_arrival = pd.Timestamp(task["arrival_time"])
            if finish - pd.Timedelta(seconds=duration) < task_arrival:
                arrivals_ok = False
            if finish > task_deadline:
                deadlines_ok = False
            delay_limit = min(config.max_delay_seconds, float(task.get("max_delay_seconds", config.max_delay_seconds)))
            if float(row["delay_seconds"]) > delay_limit + 1e-9:
                max_delay_ok = False
            first, last = math.floor(start_time / 3600), math.floor(math.nextafter(start_time + duration, -math.inf) / 3600)
            if first < 0 or last >= len(carbon):
                emissions_ok = False
                row["independent_emissions_g_co2e"] = None
                continue
            total = 0.0
            for hour in range(first, last + 1):
                overlap = min(start_time + duration, (hour + 1) * 3600) - max(start_time, hour * 3600)
                total += energy * overlap / duration * float(carbon.iloc[hour]["carbon_intensity"])
            recalculated += total
            row["independent_emissions_g_co2e"] = total
            reported = row.get("estimated_emissions_g_co2e", "")
            if reported not in ("", None) and abs(float(reported) - total) > 1e-7:
                emissions_ok = False
        events_by_resource = {}
        for row in scheduled:
            start_time = float(row["scheduled_start_time"])
            end_time = float(row["scheduled_end_time"])
            cpu = float(row["cpu_cores"])
            events_by_resource.setdefault(row["resource_id"], []).extend([(end_time, -cpu), (start_time, cpu)])
        for resource_id, events in events_by_resource.items():
            used = 0.0
            capacity = resource_capacities[resource_id]
            for _, delta in sorted(events):
                used += delta
                if used > capacity + 1e-9:
                    capacity_ok = False
        if scheduled:
            audit_tasks = pd.DataFrame([{
                "start_time": float(row["scheduled_start_time"]),
                "duration_seconds": float(row["duration_seconds"]),
                "energy_kwh": float(row["energy_kwh"]),
            } for row in scheduled])
            audit_carbon = carbon[["carbon_intensity"]].copy()
            audit_carbon["simulation_hour"] = range(len(audit_carbon))
            try:
                independent_total = calculate_schedule_emissions(audit_tasks, audit_carbon)
                if emissions_ok and abs(independent_total - recalculated) > 1e-7:
                    emissions_ok = False
            except ValueError:
                emissions_ok = False
            for resource_id, capacity in resource_capacities.items():
                subset = [row for row in scheduled if row["resource_id"] == resource_id]
                if not subset:
                    continue
                try:
                    validate_schedule_capacity(pd.DataFrame([{
                        "start_time": float(row["scheduled_start_time"]),
                        "duration_seconds": float(row["duration_seconds"]),
                        "cpu_cores": float(row["cpu_cores"]),
                    } for row in subset]), cpu_capacity=capacity)
                except ValueError:
                    capacity_ok = False
        trace_decisions = [row["decision"] for row in rows_out]
        validation[strategy] = {
            "emissions_recalculation": "passed" if emissions_ok else "failed",
            "cpu_capacity": "passed" if capacity_ok else "failed",
            "deadlines": "passed" if deadlines_ok else "failed",
            "arrivals": "passed" if arrivals_ok else "failed",
            "maximum_delay": "passed" if max_delay_ok else "failed",
            "dependencies": "not_performed",
            "named_resources": "passed" if resource_mode == "multi" and capacity_ok else "failed" if resource_mode == "multi" else "not_performed",
        }
        analytics[strategy] = {
            "tasks_total": len(rows_out), "scheduled": len(scheduled),
            "pending": len(rows_out) - len(scheduled),
            "rescheduled": sum(float(row["delay_seconds"] or 0) > 0 for row in scheduled),
            "retained": sum(float(row["delay_seconds"] or 0) <= 0 for row in scheduled),
            "average_shift_seconds": sum(float(row["delay_seconds"] or 0) for row in scheduled) / len(scheduled) if scheduled else None,
            "deadline_compliance_percent": (100 * sum((pd.Timestamp(carbon.iloc[0]["timestamp"]) + pd.Timedelta(seconds=float(row["scheduled_end_time"]))) <= pd.Timestamp(row["deadline_time"]) for row in scheduled) / len(scheduled)) if scheduled else None,
            "cpu_utilization_percent": (100 * sum(float(row["cpu_cores"]) * float(row["duration_seconds"]) for row in scheduled) / (sum(resource_capacities.values()) * (max(float(row["scheduled_end_time"]) for row in scheduled) - min(float(row["scheduled_start_time"]) for row in scheduled)))) if scheduled and max(float(row["scheduled_end_time"]) for row in scheduled) > min(float(row["scheduled_start_time"]) for row in scheduled) else 0.0,
            "energy_kwh": sum(float(row["energy_kwh"] or 0) for row in scheduled),
            "emissions_g_co2e": recalculated if emissions_ok else None,
            "emissions_validation": validation[strategy]["emissions_recalculation"],
            "decision_counts": {key: trace_decisions.count(key) for key in sorted(set(trace_decisions))},
        }
    fifo_ids = [row["task_id"] for row in ledgers["fifo"]]
    trace_ids = [row["task_id"] for row in ledgers["trace"]]
    reconciliation = fifo_ids == trace_ids and len(set(fifo_ids)) == len(fifo_ids) and len(fifo_ids) == len(workload)
    for name in ("fifo", "trace"):
        validation[name]["ledger_reconciliation"] = "passed" if reconciliation else "failed"
    validation["trace"]["fifo_trace_ledger_reconciliation"] = "passed" if reconciliation else "failed"
    validation["trace"]["forecast_evaluation"] = "not_performed"
    if mode == "trace_forecast":
        try:
            from src.evaluation.forecast_validation import validate_rolling_forecasts
            forecast_records = pd.read_csv(forecast_source)
            if "covered" in forecast_records:
                forecast_records["covered"] = forecast_records["covered"].astype(str).str.lower().eq("true")
            validate_rolling_forecasts(forecast_records, carbon)
            validation["trace"]["forecast_evaluation"] = "passed"
        except Exception:
            validation["trace"]["forecast_evaluation"] = "failed"
    fifo_by_id = {row["task_id"]: row for row in ledgers["fifo"] if row["task_status"] == "executed" and row.get("independent_emissions_g_co2e") is not None}
    trace_by_id = {row["task_id"]: row for row in ledgers["trace"] if row["task_status"] == "executed" and row.get("independent_emissions_g_co2e") is not None}
    common_ids = sorted(set(fifo_by_id) & set(trace_by_id))
    baseline_emissions = sum(float(fifo_by_id[task_id]["independent_emissions_g_co2e"]) for task_id in common_ids)
    optimized_emissions = sum(float(trace_by_id[task_id]["independent_emissions_g_co2e"]) for task_id in common_ids)
    comparison = None
    if common_ids:
        avoided = baseline_emissions - optimized_emissions
        comparison = {"shared_completed_tasks": len(common_ids),
                      "original_common_emissions_g": baseline_emissions,
                      "optimized_common_emissions_g": optimized_emissions,
                      "absolute_emissions_avoided_g": avoided,
                      "percentage_emissions_reduction": avoided / baseline_emissions * 100 if baseline_emissions else None,
                      "whole_fifo_emissions_g": analytics["fifo"]["emissions_g_co2e"],
                      "whole_trace_emissions_g": analytics["trace"]["emissions_g_co2e"]}
    forecast_frame = pd.read_csv(forecast_source)
    forecast_columns = [column for column in (
        "forecast_origin_utc", "timestamp_utc", "horizon_hours",
        "predicted_carbon_intensity", "lower_bound", "upper_bound",
    ) if column in forecast_frame]
    if forecast_columns and "forecast_origin_utc" in forecast_frame:
        latest_origin = forecast_frame["forecast_origin_utc"].astype(str).max()
        selected_forecasts = forecast_frame.loc[
            forecast_frame["forecast_origin_utc"].astype(str) == latest_origin,
            forecast_columns,
        ].to_dict(orient="records")
    else:
        selected_forecasts = []
    result = {
        "run_id": output.name, "workspace_id": workspace_id,
        "created_at": datetime.now(timezone.utc).isoformat(), "carbon_mode": mode,
        "carbon_provenance": provenance, "carbon_start": start.isoformat(),
        "carbon_unit": "gCO2e/kWh", "config": {**json.loads(json.dumps(config.__dict__)), "resource_mode": resource_mode, "resource_capacities": resource_capacities},
        "summary": summary, "schedules": ledgers, "analytics": analytics,
        "carbon_timeline": [{"timestamp": pd.Timestamp(row.timestamp).isoformat(),
                              "carbon_intensity": float(row.carbon_intensity),
                              "record_type": (row.record_type if hasattr(row, "record_type") else "historical_observation" if mode == "trace_forecast" else "user_supplied_observation"),
                              "provenance": provenance}
                             for row in carbon.itertuples(index=False)],
        "forecast_records": selected_forecasts,
        "comparison": comparison, "validation": validation,
        "limitations": ["Automatic resource selection is unavailable; multi-resource mode requires fixed assignments.", "Dependencies, GPU, memory, and resource availability are not scheduled.", "Uploaded future scenarios are user-supplied inputs; their uncertainty bounds are not calibrated.", "Externally supplied task energy is used for emissions."]
    }
    (output / "dashboard_result.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    (folder / "latest_run.txt").write_text(output.name, encoding="utf-8")
    return result


def latest_result(workspace_id: str):
    folder = _folder(workspace_id)
    marker = folder / "latest_run.txt"
    if not marker.is_file():
        raise WorkspaceError("No scheduling run is available yet")
    result_path = folder / marker.read_text(encoding="utf-8").strip() / "dashboard_result.json"
    if not result_path.is_file():
        raise WorkspaceError("Scheduling result could not be found")
    return json.loads(result_path.read_text(encoding="utf-8"))
