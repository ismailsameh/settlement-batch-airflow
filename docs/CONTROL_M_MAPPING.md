# Control-M to Airflow 3.4 mapping

How each Control-M concept used in a bank's nightly batch maps to Airflow 3.4, and where this repo
shows it. File paths are relative to the repository root.

## The concepts you asked about

| Control-M | Airflow 3.4 equivalent | Where in this repo |
|---|---|---|
| **Folder** (a set of jobs ordered and run together) | A **DAG**. A sub-folder or SMART folder maps to a **TaskGroup**. | `dags/daily_settlement.py`: DAG `daily_settlement`. TaskGroups `nova`, `orbit`, `quasar` (one lane per scheme). |
| **Job** | A **task** (an operator instance or a TaskFlow `@task`). | `dags/daily_settlement.py`: e.g. `validate_files`, `nova.load`, `reconcile`. |
| **In/out conditions** inside a folder | **Task dependencies** (`>>`) and TaskFlow data passing (XCom of small values). | `dags/daily_settlement.py`, bottom of the file: `watcher >> manifest`, `prepared >> loaded`, `reconcile(business_date, loads)` (fan-in). |
| **In/out conditions** across folders (global conditions) | **Assets** (data-aware scheduling). The producer task declares `outlets=[asset]` (out-condition); the consumer DAG has `schedule=[asset]` (in-condition). The asset event's `extra` carries the order date, like a condition's ODAT. | Out: task `reconcile` in `dags/daily_settlement.py` (`outlets=[DAILY_RECON]`, sets `extra={"business_date": ...}`). In: `dags/weekly_report.py` (`schedule=[DAILY_RECON]`, reads `triggering_asset_events`). Asset defined in `src/acme_settlement/orchestration.py`. |
| **File watcher** | A **sensor**. Deferrable sensors wait in the triggerer (asyncio) and hold no worker slot. `timeout` is the cut-off; a timeout fails the task without retries. | Tasks `wait_for_nova`, `wait_for_orbit`, `wait_for_quasar`: `SFTPSensor(deferrable=True, timeout=..., poke_interval=...)` watching the `.sha256` trigger file. Cut-off: `SETTLEMENT_FILE_WAIT_TIMEOUT_MINUTES`. |
| **Cyclic job** | No direct equivalent. Polling "until it arrives" is what a sensor does (the trigger re-checks every `poke_interval`). Repeating work on a fixed cycle is a DAG on a short cron (`*/15 * * * *`) with `catchup=False` and `max_active_runs=1`. | Not needed here: the file watchers above replace the classic "cyclic job that checks for the file". Poll interval: `SETTLEMENT_POKE_INTERVAL_SECONDS` (20 s in `.env.example`). |
| **Quantitative resource** | A **pool** (N slots; each task takes one). Deferred sensors take no slot (`include_deferred: false`). | `config/pools.json` (`sftp_sessions` = 2, `target_db` = 2), imported by `airflow-init` in `docker-compose.yml`. Used by `validate_files` and `*.download` (`sftp_sessions`), `prepare_target`, `*.load`, `reconcile` and the weekly tasks (`target_db`). Three lanes and two slots means one download waits, as with a Control-M resource. |
| **Rerun** | **Clear** a task instance (optionally with everything downstream). It runs again in the same DAG run, with the same logical date. Only safe when tasks are idempotent, which every task here is. | `make rerun DATE=2026-12-15 TASK=validate_files` (wraps `airflow tasks clear ... --downstream`). Tested end to end: `tests/e2e/test_daily_settlement_e2e.py::test_bad_trailer_stops_the_day_until_a_corrected_file_is_rerun`. |
| **Force OK** | **Mark as success** (UI: task, "Mark state as", Success; or REST `PATCH /api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}` with `{"new_state": "success"}`). Downstream tasks then run. Airflow writes it to the audit log. | Any task. Typical case here: `notify` failed because the mail relay is down, ops sent `settlement_report.md` by hand, then marked `notify` as success so the day shows green. |
| **SLA management** | **Deadline Alerts** (new in Airflow 3.1, still marked experimental in 3.4). The Airflow 2 `sla` / `sla_miss_callback` were removed in 3.0. | `src/acme_settlement/orchestration.py`: `deadline_alert()` = `DeadlineAlert(reference=DAGRUN_LOGICAL_DATE, interval=1 day + SETTLEMENT_DEADLINE_HOURS, callback=AsyncCallback(SmtpNotifier, ...))`, attached with `deadline=` in `dags/daily_settlement.py`. The callback runs in the triggerer. The `notify` task also adds `[LATE]` to the report subject when the batch finishes after the deadline. |

## Other Control-M habits, for completeness

| Control-M | Airflow 3.4 | Where |
|---|---|---|
| Order date (ODAT), `%%ODATE` | The run's **data interval**. Here: business date D = `data_interval_start`; the run starts at `data_interval_end` (D+1 04:00 UTC). In templates: `{{ data_interval_start }}`, `{{ ds }}`. | `business_date_of()` in `src/acme_settlement/orchestration.py`, task `resolve_business_date`. |
| Scheduling calendar ("every day at 04:00") | A **timetable**. Explicitly `CronDataIntervalTimetable`, because a bare cron string means `CronTriggerTimetable` in Airflow 3. | `schedule=CronDataIntervalTimetable(...)` in `dags/daily_settlement.py`. |
| Ordering missed days after an outage | **Catchup** (`catchup=True`; the Airflow 3 default is `False`). | `dags/daily_settlement.py`. |
| Running one order date at a time, oldest first | `max_active_runs=1` with catchup. `depends_on_past=True` would add "wait until the previous day succeeded" (not used, see `docs/INTERVIEW.md`). | `dags/daily_settlement.py`. |
| Ordering a job for a past date | A **backfill** (`airflow backfill create --from-date 2026-12-12T04:00:00+00:00 --to-date 2026-12-12T04:00:00+00:00`) or a manual run with a logical date. | README, "What happens when a file is late or bad". |
| Rerun on failure (max reruns, interval) | `retries`, `retry_delay`, `retry_exponential_backoff` (a multiplier since 3.2) and `max_retry_delay`. A **retry policy** (Airflow 3.3+) decides per exception. | `default_args()` and `RETRY_POLICY` in `src/acme_settlement/orchestration.py`: `DataQualityError` fails at once; other errors retry after 30-60 s, 60-120 s, then 120-240 s (backoff with jitter, capped at 10 min). |
| On-Do actions, Shout (notify on failure) | `on_failure_callback` with a **notifier**. | `FailureAlert` in `src/acme_settlement/orchestration.py` (SMTP provider's `SmtpNotifier`), set for every task in `default_args()`. |
| Hold / Free | Pause / unpause the DAG. | Airflow UI or `airflow dags pause daily_settlement`. |
| Kill | Mark the task as failed. | Airflow UI. |
| Job output (sysout) | Task logs. | Airflow UI, or `docker compose logs`. |
| Confirm (manual approval) | Human-in-the-loop operators (Airflow 3.1+). | Not used here. |
