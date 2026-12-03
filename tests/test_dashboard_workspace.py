import base64
import http.client
import io
import json
import threading
import shutil
import uuid
from http.server import ThreadingHTTPServer
from urllib.parse import quote

import pandas as pd
import pytest

from dashboard import workspace
from dashboard.server import Handler


@pytest.fixture
def workspace_store(monkeypatch):
    parent = (workspace.ROOT / "results").resolve()
    store = parent / f".dashboard-test-{uuid.uuid4().hex}"
    assert store.resolve().is_relative_to(parent)
    store.mkdir(parents=True)
    monkeypatch.setattr(workspace, "STORE", store)
    try:
        yield store
    finally:
        if store.resolve().is_relative_to(parent) and store.exists():
            shutil.rmtree(store)


def _encoded(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def _task(task_id="task-a", arrival="2030-01-01T01:00:00Z"):
    return {
        "task_id": task_id,
        "task_name": "Example task",
        "arrival_time": arrival,
        "duration_seconds": 600,
        "deadline": "2030-01-01T05:00:00Z",
        "energy_kwh": 0.01,
        "cpu_cores": 1,
    }


def test_workload_csv_column_detection_and_mapping():
    content = "id,name,arrival,duration,deadline,energy\nt1,Build,2030-01-01T01:00:00Z,600,2030-01-01T03:00:00Z,0.02\n"
    tasks, errors = workspace.parse_workload_file("jobs.csv", _encoded(content))
    assert not errors
    assert tasks[0]["task_id"] == "t1"
    assert tasks[0]["energy_kwh"] == pytest.approx(0.02)
    assert tasks[0]["cpu_cores"] == 1


def test_xlsx_workload_upload_when_excel_engine_is_installed():
    pytest.importorskip("openpyxl")
    frame = pd.DataFrame([_task()])
    buffer = io.BytesIO()
    frame.to_excel(buffer, index=False)
    content = base64.b64encode(buffer.getvalue()).decode("ascii")
    tasks, errors = workspace.parse_workload_file("jobs.xlsx", content)
    assert not errors
    assert tasks[0]["task_id"] == "task-a"


def test_xls_workload_upload_when_excel_engine_is_installed():
    pytest.importorskip("xlrd")
    pytest.importorskip("xlwt")
    frame = pd.DataFrame([_task()])
    buffer = io.BytesIO()
    frame.to_excel(buffer, index=False, engine="xlwt")
    content = base64.b64encode(buffer.getvalue()).decode("ascii")
    tasks, errors = workspace.parse_workload_file("jobs.xls", content)
    assert not errors
    assert tasks[0]["task_id"] == "task-a"


def test_workload_missing_required_energy_is_rejected_without_invention():
    content = "task_id,task_name,arrival_time,duration_seconds,deadline\nt1,Build,2030-01-01T01:00:00Z,600,2030-01-01T03:00:00Z\n"
    with pytest.raises(workspace.WorkspaceError, match="energy_kwh"):
        workspace.parse_workload_file("jobs.csv", _encoded(content))


def test_invalid_workload_file_type_and_oversize_are_rejected():
    with pytest.raises(workspace.WorkspaceError, match="Only CSV"):
        workspace.parse_workload_file("jobs.json", _encoded("{}"))
    with pytest.raises(workspace.WorkspaceError, match="10 MB"):
        workspace.parse_workload_file("jobs.csv", "a" * (workspace.MAX_UPLOAD_BYTES * 2))


def test_duplicate_task_ids_are_reported_and_valid_rows_kept():
    tasks, errors = workspace.normalize_workload_records([_task(), _task()])
    assert len(tasks) == 1
    assert errors[0]["row"] == 3
    assert "Duplicate" in errors[0]["error"]


def test_carbon_units_convert_to_gco2e_per_kwh():
    records, errors = workspace.normalize_carbon_records(
        [
            {"timestamp": "2030-01-01T00:00:00Z", "carbon_intensity": 0.5},
            {"timestamp": "2030-01-01T01:00:00Z", "carbon_intensity": 0.4},
        ],
        unit="kgCO2e/kWh",
    )
    assert not errors
    assert records[0]["carbon_intensity"] == pytest.approx(500)
    assert records[1]["carbon_intensity"] == pytest.approx(400)


def test_carbon_scenario_uncertainty_bounds_convert_and_must_contain_value():
    records, errors = workspace.normalize_carbon_records([
        {"timestamp": "2030-01-01T00:00:00Z", "carbon_intensity": 0.5,
         "lower_bound": 0.4, "upper_bound": 0.7},
    ], unit="kgCO2e/kWh")
    assert not errors
    assert records[0]["lower_bound"] == pytest.approx(400)
    assert records[0]["upper_bound"] == pytest.approx(700)
    _, errors = workspace.normalize_carbon_records([
        {"timestamp": "2030-01-01T00:00:00Z", "carbon_intensity": 0.5,
         "lower_bound": 0.6, "upper_bound": 0.7},
    ])
    assert "must contain" in errors[0]["error"]


def test_carbon_duplicate_timestamp_and_negative_intensity_are_reported():
    records, errors = workspace.normalize_carbon_records([
        {"timestamp": "2030-01-01T00:00:00Z", "carbon_intensity": 12},
        {"timestamp": "2030-01-01T00:00:00Z", "carbon_intensity": 15},
        {"timestamp": "2030-01-01T01:00:00Z", "carbon_intensity": -1},
    ])
    assert len(records) == 1
    assert len(errors) == 2
    assert "Duplicate" in errors[0]["error"]
    assert "non-negative" in errors[1]["error"]


def test_carbon_chronology_validation_does_not_silently_sort():
    _, errors = workspace.normalize_carbon_records([
        {"timestamp": "2030-01-01T01:00:00Z", "carbon_intensity": 12},
        {"timestamp": "2030-01-01T00:00:00Z", "carbon_intensity": 15},
    ])
    assert any("chronological order" in error["error"] for error in errors)


def test_run_rejects_historical_only_carbon_as_future_forecast(workspace_store):
    workspace_id = workspace.create_workspace([_task()])
    old = pd.Timestamp.now(tz="UTC").floor("h") - pd.Timedelta(hours=3)
    workspace.save_carbon(workspace_id, [
        {"timestamp": (old + pd.Timedelta(hours=i)).isoformat(), "carbon_intensity": 500}
        for i in range(3)
    ])
    with pytest.raises(workspace.WorkspaceError, match="historical observations"):
        workspace.run_workspace(workspace_id, {"carbon_mode": "uploaded_scenario"})


def test_run_rejects_prestarted_task_status(workspace_store):
    task = _task()
    task["status"] = "running"
    workspace_id = workspace.create_workspace([task])
    with pytest.raises(workspace.WorkspaceError, match="cannot import pre-started"):
        workspace.run_workspace(workspace_id, {"carbon_mode": "uploaded_scenario"})


def test_run_uses_trace_event_engine_and_reconciles_supplied_energy(workspace_store):
    workspace_id = workspace.create_workspace([_task()])
    start = pd.Timestamp.now(tz="UTC").floor("h") + pd.Timedelta(days=3)
    carbon = [
        {"timestamp": (start + pd.Timedelta(hours=i)).isoformat(),
         "carbon_intensity": float(500 - 30 * min(i, 5))}
        for i in range(12)
    ]
    workspace.save_carbon(workspace_id, carbon)
    task = _task(arrival=(start + pd.Timedelta(hours=1)).isoformat())
    task["deadline"] = (start + pd.Timedelta(hours=5)).isoformat()
    workspace.save_workload(workspace_id, [task])

    result = workspace.run_workspace(workspace_id, {
        "carbon_mode": "uploaded_scenario", "cpu_capacity": 2,
        "max_delay_seconds": 3600, "forecast_horizon": 4,
        "risk_weight": 0.5,
    })

    trace = result["schedules"]["trace"][0]
    assert result["summary"]["completed"] is True
    assert trace["task_status"] == "executed"
    assert float(trace["energy_kwh"]) == pytest.approx(0.01)
    assert result["validation"]["trace"]["ledger_reconciliation"] == "passed"
    assert result["validation"]["trace"]["emissions_recalculation"] == "passed"
    assert result["validation"]["trace"]["forecast_evaluation"] == "not_performed"
    assert result["carbon_provenance"].startswith("User-supplied future carbon scenario")
    assert result["comparison"]["shared_completed_tasks"] == 1
    assert result["comparison"]["original_common_emissions_g"] == pytest.approx(4.7)
    assert result["comparison"]["optimized_common_emissions_g"] <= result["comparison"]["original_common_emissions_g"]


def test_combined_mode_separates_uploaded_history_from_future_scenario(workspace_store):
    now = pd.Timestamp.now(tz="UTC")
    start = now.floor("h") - pd.Timedelta(hours=2)
    carbon = []
    for i in range(12):
        point = {"timestamp": (start + pd.Timedelta(hours=i)).isoformat(),
                 "carbon_intensity": 400 + i * 5}
        if i >= 3:
            point.update({"lower_bound": 350 + i * 5, "upper_bound": 450 + i * 5})
        carbon.append(point)
    arrival = start + pd.Timedelta(hours=4)
    task = _task(arrival=arrival.isoformat())
    task["deadline"] = (arrival + pd.Timedelta(hours=3)).isoformat()
    workspace_id = workspace.create_workspace([task])
    workspace.save_carbon(workspace_id, carbon)
    result = workspace.run_workspace(workspace_id, {
        "carbon_mode": "combined", "cpu_capacity": 2, "max_delay_seconds": 3600,
    })
    assert result["carbon_mode"] == "combined"
    assert "historical rows are observations" in result["carbon_provenance"]
    assert result["forecast_records"]
    assert result["forecast_records"][0]["upper_bound"] > result["forecast_records"][0]["predicted_carbon_intensity"]


def test_manual_workload_api_get_and_reset(workspace_store):
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
    try:
        body = json.dumps({"tasks": [_task()]})
        connection.request("POST", "/api/workloads/manual", body, {"Content-Type": "application/json"})
        response = connection.getresponse()
        created = json.loads(response.read())
        assert response.status == 200
        workspace_id = created["workspace_id"]

        connection.request("GET", f"/api/workloads?workspace_id={quote(workspace_id)}")
        response = connection.getresponse()
        assert json.loads(response.read())["tasks"][0]["task_id"] == "task-a"

        updated_task = _task()
        updated_task["task_name"] = "Edited task"
        update_body = json.dumps({"workspace_id": workspace_id, "tasks": [updated_task]})
        connection.request("POST", "/api/workloads/manual", update_body, {"Content-Type": "application/json"})
        response = connection.getresponse()
        assert response.status == 200
        connection.request("GET", f"/api/workloads?workspace_id={quote(workspace_id)}")
        response = connection.getresponse()
        assert json.loads(response.read())["tasks"][0]["task_name"] == "Edited task"

        connection.request("DELETE", f"/api/workloads?workspace_id={quote(workspace_id)}")
        response = connection.getresponse()
        assert response.status == 200
        connection.request("GET", f"/api/workloads?workspace_id={quote(workspace_id)}")
        response = connection.getresponse()
        assert json.loads(response.read())["tasks"] == []
    finally:
        connection.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_multi_resource_runs_each_assigned_cpu_pool_with_its_capacity(workspace_store):
    start = pd.Timestamp.now(tz="UTC").floor("h") + pd.Timedelta(days=3)
    carbon = [
        {"timestamp": (start + pd.Timedelta(hours=i)).isoformat(),
         "carbon_intensity": float(500 - 20 * min(i, 5))}
        for i in range(12)
    ]
    tasks = []
    for task_id, resource_id in (("task-a", "cpu-a"), ("task-b", "cpu-b")):
        task = _task(task_id, (start + pd.Timedelta(hours=1)).isoformat())
        task.update({"deadline": (start + pd.Timedelta(hours=5)).isoformat(), "resource_id": resource_id})
        tasks.append(task)
    workspace_id = workspace.create_workspace(tasks)
    workspace.save_carbon(workspace_id, carbon)

    result = workspace.run_workspace(workspace_id, {
        "carbon_mode": "uploaded_scenario", "resource_mode": "multi",
        "resources": [{"resource_id": "cpu-a", "cpu_capacity": 1}, {"resource_id": "cpu-b", "cpu_capacity": 1}],
        "max_delay_seconds": 3600, "forecast_horizon": 4,
    })

    trace_rows = result["schedules"]["trace"]
    assert {row["resource_id"] for row in trace_rows} == {"cpu-a", "cpu-b"}
    assert all(row["task_status"] == "executed" for row in trace_rows)
    assert trace_rows[0]["scheduled_start_time"] == trace_rows[1]["scheduled_start_time"]
    assert result["validation"]["trace"]["named_resources"] == "passed"
    assert set(result["summary"]["resources"]) == {"cpu-a", "cpu-b"}
