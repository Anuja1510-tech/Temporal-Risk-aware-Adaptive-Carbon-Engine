# TRACE Interactive Platform Architecture

## Existing research system

| Area | Modules | Responsibility |
|---|---|---|
| Workload ingestion | `src/data/load_workload.py`, `src/data/validate_data.py`, `src/data/validate_workload_stream.py`, `src/data/task_identity.py` | Research workload validation, stable identities, streaming validation, chronological sorting, duplicate detection |
| Carbon and energy | `src/data/prepare_carbon.py`, `src/data/energy_model.py`, `src/data/hourly_emissions.py`, `src/data/integrate_emissions.py` | Observed hourly carbon inputs, assumed CPU-power energy, interval emissions allocation |
| Forecasting | `src/forecasting/rolling_forecast.py`, `src/forecasting/seasonal_naive.py`, `src/forecasting/uncertainty.py` | Four-hour rolling Seasonal Naive replay and conformal-style uncertainty bounds |
| Scheduling | `src/scheduler/event_engine.py`, `src/scheduler/carbon_benefit.py`, `src/scheduler/forecast_adapter.py`, `src/scheduler/constraints.py` | Streaming event simulation, existing uncertainty-adjusted candidate scoring, CPU interval reservation, deadline/max-delay feasibility |
| Evaluation | `src/evaluation/phase6_execution.py`, `src/evaluation/forecast_validation.py`, `src/evaluation/scheduler_metrics.py`, `scripts/verify_phase6_emissions.py` | Research-scale execution, forecast checks, ledger and observed-emissions reconciliation |
| Historical dashboard | `dashboard/server.py`, `dashboard/index.html`, `dashboard/app.js`, `dashboard/styles.css` | Local standard-library HTTP server and vanilla JavaScript views over fixed Phase 6 artifacts |

## Existing TRACE execution flow

1. The research workload is streamed, validated, assigned stable IDs, and externally sorted by release time and task ID.
2. Rolling forecast rows are loaded with exact origin/target/hour alignment checks. The scheduler deliberately drops forecast actuals before decisions.
3. At each release, the event engine advances task lifecycle events, scores feasible hourly candidates with `calculate_carbon_benefit`, and reserves selected intervals in its CPU capacity calendar. Running and future committed tasks stay reserved.
4. The engine writes a per-task ledger. Energy is normally estimated from duration, CPU cores, and the documented 10 W/core assumption; emissions use observed carbon split over occupied hours.
5. Evaluation independently reconciles IDs, constraints, emissions, forecast accuracy, and recovery artifacts.

## Interactive workflow added

`dashboard/workspace.py` handles CSV/XLS/XLSX parsing, common task normalization, unit conversion, workspace-scoped files, and preparation of engine input. `dashboard/server.py` preserves `/api/dashboard` and `/api/health`, and adds JSON APIs for upload, manual workloads, carbon, scheduling, Gantt, analytics, validation, and CSV export. `dashboard/workspace.js` drives the vanilla frontend without a build tool. User data is stored in ignored `results/dashboard_user_data/<workspace-id>/` directories, separate from project research inputs and outside the static web root.

For a scheduling run, the service converts UTC arrival/deadline timestamps to seconds from the carbon timeline, assigns internal engine IDs after chronological ordering, retains user task IDs for display, and invokes `run_event_simulation` for FIFO and TRACE. The event engine accepts optional per-task energy, deadline, and delay-limit fields while keeping the existing global defaults for historical input. This gives an original FIFO schedule and a TRACE schedule from actual engine output. A second emissions pass and CPU/deadline/ledger checks produce status-bearing validation results.

The TRACE historical mode uses the project IN-WE observed series and persisted rolling Seasonal Naive replay. It is a historical backtest, not a live forecast service. Uploaded carbon rows are classified against current UTC time. Historical-only uploads cannot be used as forecasts. Uploaded-scenario mode uses future-dated rows as scenario inputs. Combined mode requires historical observations and future scenario rows in the same uploaded hourly series: historical rows remain observations and only future rows become forecasts. Optional lower/upper columns are converted with the intensity unit, must contain the supplied intensity, and feed the scheduler's existing upper-bound risk penalty. Missing bounds default to the supplied scenario value; this is zero-width supplied uncertainty, not calibrated certainty. Uploaded modes do not run forecast calibration.

## Current capability boundaries

- Single-resource mode uses one fungible CPU pool. Multi-resource mode supports fixed task-to-resource assignments with a configured CPU capacity per resource by running the existing event scheduler independently for each assigned pool. It does not search for a compatible resource, model resource availability windows, or coordinate tasks that could move between pools. GPU, memory, and dependency ordering are retained as workload metadata but are not enforced.
- Uploaded scenario rows may include lower/upper intensity bounds. Missing bounds produce a zero-width interval; supplied bounds are not calibrated.
- Optional original start/end fields are retained as input metadata but FIFO is the generated comparison baseline; the uploaded original schedule is not replayed.
- The TRACE historical artifacts cover the existing short research window. They do not provide a new arbitrary-horizon forecast. Arbitrary new schedules need a user-supplied future carbon scenario.
- Imported task statuses marked started/running/committed are rejected. The event engine retains tasks it starts or commits inside a run, but this dashboard does not restore a live scheduler's pre-existing state.
- Dashboard runs are bounded to 20,000 tasks and 10 MB uploads. Research-scale streaming and full Phase 6 artifacts remain unchanged.
- Excel support is XLSX through `openpyxl` and XLS through `xlrd`.

## Reusable interfaces

- `run_event_simulation(...)` is the interactive execution path; it preserves checkpointing, ledgers, the candidate policy, and observed emissions.
- `EventSchedulerConfig` carries CPU capacity, max delay, forecast horizon, risk weight, and assumed CPU power.
- `validate_rolling_forecasts(...)` checks the persisted TRACE replay against observed data.
- `calculate_carbon_benefit(...)` preserves the existing uncertainty penalty and candidate decision rule.
- `estimate_energy_kwh(...)` remains the default for historical tasks without an explicit energy column; user task energy is passed through unchanged for dashboard runs.

## Test map

Existing tests cover candidate scoring, capacity constraints, checkpoint recovery, forecast adapters, streaming identity, emissions, and evaluation. `tests/test_dashboard_workspace.py` covers upload normalization, unit and chronology checks, run-scoped API CRUD, safe rejection of historical-only scenarios, single-resource and fixed multi-resource runs, and emissions reconciliation through the existing event engine.
