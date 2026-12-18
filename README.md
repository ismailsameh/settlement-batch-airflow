# settlement-batch-airflow

[![CI](https://github.com/ismailsameh/settlement-batch-airflow/actions/workflows/ci.yml/badge.svg)](https://github.com/ismailsameh/settlement-batch-airflow/actions/workflows/ci.yml)

A daily card-scheme settlement batch for **Acme Payments** (a fictional company), orchestrated with
**Apache Airflow 3.4** and designed the way a bank runs a Control-M batch. All data is synthetic.

## The problem

1. Every night three card schemes (NOVA, ORBIT, QUASAR, all fictional) drop a settlement file on SFTP: sometimes late, sometimes missing, sometimes broken.
2. Acme must check each file, load it and reconcile it against its own ledger before an 08:00 UTC deadline.
3. Operations must hear at once when something is late or wrong, and be able to rerun any day safely.

## Features

- **Two DAGs, TaskFlow API.** `daily_settlement` processes one business date per run. `weekly_report` is triggered by data, not by time.
- **File watchers that wait without holding a worker.** Deferrable `SFTPSensor`s watch each scheme's `.sha256` trigger file, with a cut-off (`timeout`).
- **Validation gate.** Checksum, header, every record and the trailer's control totals are checked for all schemes before anything is loaded.
- **Fan-out / fan-in.** One `download → parse → load` lane per scheme, then one SQL reconciliation against the ledger.
- **Idempotent and date-partitioned.** Files go to `business_date=D` folders and rows to one Postgres LIST partition per day. Every write replaces its own day.
- **Catch-up, one day at a time.** Missed days run in order (`catchup=True`, `max_active_runs=1`), and you can backfill any date.
- **Retries that understand the error.** Exponential backoff for transient errors. A retry policy fails bad data at once.
- **Alerting.** Every task emails on failure through the SMTP provider's notifier. A Deadline Alert (the Airflow 3 replacement for SLAs) emails when the batch misses its deadline, and the daily report is flagged `[LATE]`.
- **Data-aware scheduling.** `reconcile` emits the `acme_daily_recon` asset, and `weekly_report` rebuilds the week-to-date report each time a day lands.
- **Quantitative resources.** Pools cap concurrent SFTP sessions and heavy database writers.
- **A simulator** that seeds the ledger and drops files that are on time, late, missing, or have a bad trailer or checksum. It also plants known reconciliation breaks, so the test checks exact results.
- **Ops ergonomics.** `make rerun DATE=... TASK=...` (Control-M rerun) and a runbook line in every alert. The [Control-M mapping](docs/CONTROL_M_MAPPING.md) covers the rest.
- **Quality gates.** ruff, mypy, 90 pytest tests (unit, DAG integrity, end-to-end with real SFTP, Postgres and SMTP) and GitHub Actions CI.

## How it works

```mermaid
flowchart LR
  subgraph D["daily_settlement · 04:00 UTC · catchup · one run at a time"]
    R[resolve_business_date] --> W1[wait_for_nova]
    R --> W2[wait_for_orbit]
    R --> W3[wait_for_quasar]
    R --> P[prepare_target]
    W1 & W2 & W3 --> V[validate_files]
    V --> N1[nova.download] --> N2[nova.parse] --> N3[nova.load]
    V --> O1[orbit.download] --> O2[orbit.parse] --> O3[orbit.load]
    V --> Q1[quasar.download] --> Q2[quasar.parse] --> Q3[quasar.load]
    P --> N3 & O3 & Q3
    N3 & O3 & Q3 --> REC[reconcile]
    REC --> REP[build_report] --> NTF[notify]
  end
  subgraph W["weekly_report · scheduled on the asset"]
    WK[weeks_to_rebuild] --> B["build (mapped)"] --> S["send (mapped)"]
  end
  REC -.->|asset event acme_daily_recon| WK
```

```mermaid
flowchart LR
  SIM["simulator<br/>(make simulate)"] -->|"NOVA/ORBIT/QUASAR_YYYYMMDD.dat + .sha256"| SFTP[(SFTP drop zone)]
  SIM -->|"core.ledger_transactions"| PG[(Postgres warehouse)]
  SFTP --> AF[Airflow 3.4<br/>LocalExecutor]
  AF -->|"settlement.* tables"| PG
  AF -->|alerts and reports| MAIL[Mailpit]
  AF -->|"reports/business_date=D/"| FS[./data]
```

### DAG graph

![daily_settlement Graph view: screenshot placeholder](docs/images/daily_settlement_graph.svg)

## Quickstart

Needs Docker with Compose v2, `make`, and about 4 GB of free RAM.

```bash
git clone https://github.com/ismailsameh/settlement-batch-airflow.git && cd settlement-batch-airflow
make up         # build + start Airflow, SFTP, Postgres, Mailpit; catch-up starts at once
make simulate   # 3 days of files: day 1 on time, day 2 one file 90 s late, day 3 one bad trailer
make test       # ruff + mypy + 90 tests (unit, DAG integrity, end-to-end) inside Docker
make down       # stop and delete everything
```

Then open the Airflow UI at <http://localhost:8080> (`airflow` / `airflow`) and the alert inbox in
Mailpit at <http://localhost:8025>. Reports are written to `./data/reports/`. `make help` lists every
target, including `make rerun DATE=YYYY-MM-DD TASK=validate_files`.

## What happens when a file is late or bad

| Situation | What the batch does | What operations get | How to fix |
|---|---|---|---|
| **On time** | Watchers see the trigger file, validation passes, every lane loads, reconciliation runs. | Daily report email with control totals and breaks. | Nothing. |
| **Late, before the cut-off** | The watcher stays *deferred* in the triggerer: no worker slot is used, and the other schemes' lanes wait at the validation gate. When the file lands, the run continues. | Nothing, unless the run then passes its deadline (see the last row). | Nothing. |
| **Missing at the cut-off** | The watcher fails with `AirflowSensorTimeout`. Sensor timeouts are never retried. `validate_files` and everything after it are `upstream_failed`, so nothing is loaded for that day. The next day still runs. | `FAILED daily_settlement.wait_for_<scheme>` with the runbook step "chase the scheme, then clear". | When the file arrives: `make rerun DATE=D TASK=wait_for_<scheme>`. |
| **Bad file** (trailer count or total, checksum, unparseable record, wrong scheme or date in the header) | `validate_files` raises `DataQualityError` listing *every* problem in every file. The retry policy fails it on try 1, because a retry cannot fix data. Nothing is loaded for that day, not even the good schemes (all-or-nothing). | `FAILED daily_settlement.validate_files` with e.g. `DataQualityError: QUASAR_20261215.dat: trailer says 366 records, file has 365`. | The scheme resends: `make simulate DATE=D SCHEME=X SCENARIO=on_time` stands in for that here. Then `make rerun DATE=D`. |
| **Trigger file present, data file missing** | Reported by `validate_files` as a bad file. | Same as above. | Same as above. |
| **File changed after validation** | `download` re-checks the SHA-256 and fails the lane. | `FAILED ...download`. | `make rerun DATE=D`. |
| **SFTP or database hiccup** | Normal retries: 3, waiting 30-60 s, then 60-120 s, then 120-240 s (exponential backoff with jitter, capped at 10 min). | An email only if the last retry fails. | Usually nothing. |
| **Finishes after the deadline** (D+1 08:00 UTC) | A Deadline Alert fires when the deadline passes, from the triggerer, even while the run is still going. The final report is also flagged `[LATE]`. | `DEADLINE MISSED daily_settlement business date D` and `[LATE] Settlement D: ...`. | Escalate; the run keeps going. |

Every rerun is safe: each step replaces only its own business date's files and rows (see the
measured idempotency check below).

## Measured run

Every number below comes from runs on 2026-12-16 (UTC) on a 2-vCPU Linux VM. Docker Hub was not
reachable from that machine, so the same pinned versions were run natively: Airflow 3.4.1 with
LocalExecutor (api-server, scheduler, dag-processor and triggerer as separate processes), PostgreSQL
16, an OpenSSH chrooted SFTP user, and `scripts/smtp_sink.py` in place of Mailpit. Settings were the
`.env.example` defaults: 20 s poke interval, 10 min cut-off, deadline 4 h after the 04:00 UTC start
and a 30 s retry delay.

| What | Result |
|---|---|
| Catch-up of 3 business dates (2026-12-13 to 15) | Runs started one at a time, oldest first. The first run's three watchers were deferred within 14 s of starting the stack. |
| 2026-12-13, all files on time | Success in 38.9 s. The watchers waited 26 s, because the files were dropped after the run had started. |
| 2026-12-14, ORBIT 90 s late | Success in 78.9 s: `wait_for_orbit` stayed deferred for 65.6 s, NOVA and QUASAR for 5 s. |
| 2026-12-15, QUASAR bad trailer | `validate_files` failed on try 1, 0 rows were loaded, 1 FAILED email. After the resend and the rerun: success in 10.6 s. |
| Rerun of a whole day (2026-12-13) | 16.9 s. Same result: 1,417 rows, 8,910,567 minor units, 10 breaks, same SHA-256 per file. |
| Missing file (backfill of 2026-12-12, cut-off set to 1 min) | `wait_for_nova` failed with `AirflowSensorTimeout` after 74.9 s, on try 1 of 4. After the file arrived and the task was cleared: success. |
| Reconciliation | 3,835 ledger rows against 3,832 scheme records. It found 33 breaks (10, 9, 14), exactly the 33 the simulator planted, for all 9 scheme-days. |
| Emails for the 3 catch-up days | 10: 3 `DEADLINE MISSED` (catch-up runs start after their deadline), 3 daily reports marked `[LATE]`, 3 weekly reports (PARTIAL 1/7, 1/7, 2/7), 1 `FAILED validate_files`. |
| Test suite (`pytest` with the E2E services, fresh clone and virtualenv) | 90 passed in 41.79 s. |

Reproduce it with Docker. The data numbers are deterministic (seed 42); the timings depend on the machine.

```bash
cp .env.example .env && echo "AIRFLOW_UID=$(id -u)" >> .env
printf "SETTLEMENT_START_DATE=2026-12-13\nSETTLEMENT_END_DATE=2026-12-15\n" >> .env
make up
make simulate TODAY=2026-12-16                               # seed 42, demo scenario
# after the bad-trailer alert for 2026-12-15:
make simulate DATE=2026-12-15 SCHEME=QUASAR SCENARIO=on_time  # corrected file
make rerun DATE=2026-12-15                                    # validate_files + downstream
docker compose exec target-db psql -U settlement -d settlement -c "
  SELECT business_date, sum(scheme_count) AS records,
         sum(missing_in_scheme_count + missing_in_ledger_count + amount_mismatch_count
             + attribute_mismatch_count) AS breaks
  FROM settlement.recon_summary GROUP BY 1 ORDER BY 1"
# expected: 2026-12-13 1417 10 | 2026-12-14 1073 9 | 2026-12-15 1342 14
```

Missing-file experiment: set `SETTLEMENT_FILE_WAIT_TIMEOUT_MINUTES=1` and
`SETTLEMENT_START_DATE=2026-12-12` in `.env`, then run `docker compose up -d` to apply them. Next run
`make simulate DATE=2026-12-12 SCENARIO=on_time`, then
`make simulate DATE=2026-12-12 SCHEME=NOVA SCENARIO=missing`, then
`docker compose exec airflow-scheduler airflow backfill create --dag-id daily_settlement --from-date 2026-12-12T04:00:00+00:00 --to-date 2026-12-12T04:00:00+00:00`.

## Design decisions

- **Business date = data interval start.** The run for day D covers `[D 04:00, D+1 04:00)` and starts at D+1 04:00. `CronDataIntervalTimetable` is set explicitly, because in Airflow 3 a bare cron string means `CronTriggerTimetable`.
- **Trigger file + atomic rename.** Watchers look for the `.sha256` sidecar, which the scheme writes last, so a half-written file is never read.
- **All-or-nothing validation gate** before any load, so the warehouse never holds a partial day.
- **Idempotency by construction.** Each (day, scheme) load is DELETE + COPY in one transaction into a LIST partition. Reconciliation is delete-and-recompute. Files are overwritten in date folders. `settlement.file_receipts` records which file version (SHA-256) was loaded.
- **Matching rules in one SQL function** (`settlement.recon_status`). The Python side only stores the results.
- **Pure core, thin DAGs.** `src/acme_settlement/` (format, validation, simulator, SQL, reports) has no Airflow imports and is unit-tested on its own. `orchestration.py` holds the Airflow glue, so the DAG files read like a runbook.
- **Small XComs only.** Paths, digests and counts pass between tasks; the data goes through files and Postgres.
- **Fail fast on data, retry on infrastructure**, through a retry policy instead of try/except in each task.
- **Everything configurable by environment** (`SETTLEMENT_*`, see `src/acme_settlement/config.py`). Connections are environment variables, so the metadata DB holds no secrets.
- **Tokens, not card numbers.** Card data is `tok_<16 hex>`, and a unit test checks that no field looks like a card number. Emails use the reserved `.example` domain.

## What works differently in Airflow 3.4

| You might expect | Current way, used here |
|---|---|
| Datasets | **Assets** (`airflow.sdk.Asset`). Since 3.4, a single-asset schedule creates one run per asset event. |
| `sla` / `sla_miss_callback` | Removed in 3.0. **Deadline Alerts** (3.1+, still experimental) with an `AsyncCallback`. |
| `email_on_failure=True` | Still accepted, but it now goes through the SMTP provider. Here: an explicit `on_failure_callback` with `SmtpNotifier`. |
| `retry_exponential_backoff=True` | A **multiplier** since 3.2 (`2.0` here). **Retry policies** (3.3) decide per exception. |
| `airflow webserver` | `airflow api-server`, plus a separate `dag-processor`. LocalExecutor tasks call the Execution API, so `AIRFLOW__CORE__EXECUTION_API_SERVER_URL` is set. |
| `schedule="0 4 * * *"` gives data intervals | It gives `CronTriggerTimetable` (no interval). `CronDataIntervalTimetable` is used explicitly. |
| `catchup` on by default | Off by default since 3.0, so it is set explicitly. |
| Manual run for date X processes X | For a data-interval timetable, a manual run processes the interval that *ends* at its logical date. To redo business date D, trigger D+1 04:00 or backfill D 04:00. |
| `psycopg2` | The Postgres provider 7 uses psycopg 3 (COPY through `cursor.copy()`). |
| `DagBag(include_examples=...)` | Removed. Tests use `DagBag(dag_folder=..., known_pools=...)`, which also rejects unknown pools. |

## Project layout

```text
dags/
  daily_settlement.py        nightly batch (TaskFlow)
  weekly_report.py           asset-triggered week-to-date report
src/acme_settlement/
  config.py                  SETTLEMENT_* settings and date-partitioned paths
  fileformat.py              file format: header / details / trailer, CSV for COPY
  validation.py              checksum, header, records, trailer control totals
  db.py                      schema, partitions, idempotent loads (psycopg 3)
  recon.py                   SQL reconciliation runner
  reports.py                 daily and weekly Markdown/CSV reports
  simulator.py               schemes + ledger simulator (python -m acme_settlement.simulator)
  orchestration.py           Airflow glue: defaults, retry policy, alerts, deadline, asset
  sql/                       schema.sql (incl. recon_status), recon_breaks.sql, recon_summary.sql
tests/
  unit/                      format, validation, simulator, config, reports, alert templates
  dags/test_dag_integrity.py imports, cycles, owners, retries, pools, serialization
  e2e/                       dag.test() against real SFTP + Postgres + SMTP
docs/
  CONTROL_M_MAPPING.md       Control-M concept -> Airflow -> file and task here
  INTERVIEW.md               15 likely questions + 3 trade-offs
config/pools.json            quantitative resources (imported by airflow-init)
scripts/                     wait-for-airflow.sh, smtp_sink.py (no-Docker mail catcher)
docker-compose.yml  Dockerfile  Makefile  .env.example  .github/workflows/ci.yml
```

## Testing

- `make test`: runs ruff, mypy and pytest inside the `dev` image, against the compose SFTP, Postgres and Mailpit.
- CI (`.github/workflows/ci.yml`) starts the same three containers from `docker-compose.yml` and runs the same checks.
- Without Docker you need an SFTP server, Postgres and an SMTP catcher. Install with `pip install -r requirements/airflow.txt -r requirements/dev.txt -c https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt`, start `python scripts/smtp_sink.py --maildir /tmp/maildir`, then run `pytest` with `E2E_SFTP_HOST`, `E2E_SFTP_PORT`, `E2E_SFTP_USER`, `E2E_SFTP_PASSWORD`, `E2E_TARGET_ADMIN_DSN`, `E2E_SMTP_HOST`, `E2E_SMTP_PORT` and `E2E_MAILDIR` set. Without those variables the two end-to-end tests are skipped.

## Limitations

- **The Docker stack was not started where this was built** (no Docker Hub access there). The compose file passes `docker compose config`, and every behaviour above was measured on a native install of the same versions. Run `make up` once and report anything that differs.
- **Deadline Alerts are experimental** in Airflow 3.4. The deadline is based on the logical date, so a *manual* run gets a deadline one day later than a scheduled run; use a backfill to redo a date.
- **`dag.test()` ignores trigger timeouts and deadlines**, so those two behaviours were verified on a real scheduler, not in the automated tests.
- **No holiday calendar**: every scheme is expected every day.
- Single currency, with no fees, interchange or FX in the reconciliation.
- Whole files are read into memory: fine for MB-sized files, not for GB.
- No retention job for staging files or old partitions.
- **Local-only security**: default passwords, `no_host_key_check` on SFTP, plain SMTP, env-var connections.
- The DAG graph image above is a placeholder until you add a screenshot.

## License

[MIT](LICENSE). The companies, card schemes, people and data here are fictional.
