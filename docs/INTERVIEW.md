# Interview notes: settlement-batch-airflow

Fifteen questions an interviewer is likely to ask, with short answers that point at the code,
then the three main trade-offs.

## Questions

**1. Walk me through one business date.**
The run for day D starts at D+1 04:00 UTC. `resolve_business_date` takes D from the data interval
start. Three deferred SFTP sensors wait for each scheme's `.sha256` trigger file. `validate_files`
checks every file (checksum, header, every record, trailer) and nothing loads unless all pass.
Then one lane per scheme runs `download`, `parse` and `load`. `reconcile` compares everything with
the ledger in SQL and emits the `acme_daily_recon` asset. Last, `build_report` and `notify` run.
See the bottom of `dags/daily_settlement.py`.

**2. Why deferrable sensors?**
A poking sensor holds a worker slot for hours. A deferred one hands the wait to the triggerer, an
asyncio loop that can hold thousands of waits, so it holds no slot. The `timeout` is the cut-off;
when it passes, Airflow raises `AirflowSensorTimeout`, which never retries. In the measured run, a
missing file failed after 74.9 s with a 1-minute cut-off, on try 1 of 4 (README, "What happens").

**3. How do you know a file is complete before reading it?**
The scheme writes the data file first and the `.sha256` sidecar last, and each upload is a
temporary name plus an atomic rename (`SftpDropZone.put` in `src/acme_settlement/simulator.py`). The
sensor waits for the sidecar only. `validate_files` checks the SHA-256, and `download` checks it
again after the copy, so a file swapped in between is caught.

**4. Why validate all files before loading any?**
So the warehouse never holds half a day. If QUASAR's trailer is wrong, NOVA and ORBIT are not
loaded either, and reconciliation never runs on partial data. The E2E test checks that a bad day
leaves zero rows (`test_bad_trailer_stops_the_day_until_a_corrected_file_is_rerun`).

**5. How is each task idempotent?**
Every output belongs to one business date. Staging and report files are overwritten in
`business_date=D` folders. Each load does DELETE plus COPY for (D, scheme) in one transaction
(`load_scheme_csv` in `src/acme_settlement/db.py`). Reconciliation deletes and recomputes D's
rows. Proof: rerunning a whole day gave the same 1,417 rows, the same 10 breaks and the same
file digests.

**6. How do retries work, and why doesn't a bad file retry?**
`default_args()` in `src/acme_settlement/orchestration.py` sets 3 retries with backoff:
`retry_exponential_backoff=2.0` (a multiplier since Airflow 3.2), a 30 s base and a 10-minute cap.
A retry policy (`ExceptionRetryPolicy`, Airflow 3.3) maps `DataQualityError` to `FAIL`. Bad data
cannot fix itself, so ops get the alert at once instead of after the backoff. Network or database
errors still retry.

**7. Airflow 3 removed SLAs. What do you use?**
Deadline Alerts: `DeadlineAlert(reference=DAGRUN_LOGICAL_DATE, interval=1 day + 4 h)` with an
`AsyncCallback` on the SMTP provider's `SmtpNotifier`, which runs in the triggerer. The logical
date is the start of business day D (04:00), so the deadline is D+1 08:00. The `notify` task also
marks the report `[LATE]` when the batch finishes after the deadline. Deadline Alerts are still
marked experimental, and a deadline is only checked while the scheduler runs.

**8. How do catchup and "one run at a time" work?**
`catchup=True` (the Airflow 3 default is `False`) creates the missed business dates. With
`max_active_runs=1` the scheduler runs them one at a time, oldest first. In the measured run the
three catch-up days ran in order, one after another, and the third waited until the second ended.

**9. How is `weekly_report` triggered?**
By data, not time. `reconcile` has `outlets=[DAILY_RECON]` and writes the business date into the
event's `extra`. `weekly_report` has `schedule=[DAILY_RECON]`. Since Airflow 3.4 a single-asset
schedule creates one run per event, so each run knows exactly which day landed. It rebuilds that
ISO week's report, using dynamic task mapping when events span two weeks. The report says PARTIAL
until all seven days are in, then FINAL.

**10. How does the reconciliation work?**
All the matching rules live in one SQL function, `settlement.recon_status(date)`
(`src/acme_settlement/sql/schema.sql`). It FULL OUTER JOINs the ledger and the scheme records on
(scheme, txn_id) and labels each pair MATCHED, MISSING_IN_SCHEME, MISSING_IN_LEDGER,
AMOUNT_MISMATCH or ATTRIBUTE_MISMATCH. Two statements store the breaks and per-scheme control
totals. The simulator plants known breaks, and the run found exactly the 33 it planted.

**11. How did you test it?**
Three layers. Unit tests cover the file format, validation, simulator, reports and alert templates
(no Airflow services). DAG integrity tests load the DagBag with `known_pools`, check for cycles,
owners, retries, alerts and pools, and round-trip each DAG through serialization. The end-to-end
test runs the real DAG with `dag.test()` against real SFTP, Postgres and SMTP, covering a late
file, a rerun, and a bad trailer followed by a fix and a rerun. Total: 90 tests.

**12. What does `dag.test()` not cover, and what did you do about it?**
It runs triggers inline without their timeout, and it never evaluates deadlines. So the missing-file
timeout, the Deadline Alert emails, catchup order and the asset-triggered runs were checked on a
real scheduler, triggerer and dag-processor (README, "Measured run").

**13. How does a corrected file get processed?**
Ops ask the scheme to resend. When it lands, `make rerun DATE=D TASK=validate_files` clears that
task and everything downstream for the business date. The rerun validates the new file and replaces
the day's rows, and `settlement.file_receipts` records the new file's SHA-256.

**14. What would change in production?**
Use a secrets backend instead of env-var connections, pinned SFTP host keys instead of
`no_host_key_check`, and Celery or Kubernetes executors with remote logging. Alerts would go to the
on-call tool, and SFTP sessions would stream instead of reading whole files. Add a holiday calendar,
partition retention and archiving of processed files. The compose passwords are local-only.

**15. How does this map to Control-M?**
Folder = DAG, job = task, file watcher = deferrable sensor, quantitative resource = pool, global
in/out conditions = assets, rerun = clear, Force OK = mark success, SLA = Deadline Alert. Details
and file pointers are in `docs/CONTROL_M_MAPPING.md`.

## The three main trade-offs

1. **All-or-nothing gate vs. independent schemes.** One bad scheme file blocks the whole business
   date, so a late QUASAR file also delays NOVA's figures. In return, the warehouse never holds a
   partial day and reconciliation never runs on incomplete data. The alternative is per-scheme
   gates, with reconciliation by scheme, plus a "day complete" flag.

2. **Files are read twice.** `validate_files` reads every remote file to check it, and then each
   lane downloads its file again. That keeps the gate clean, with nothing staged before every file
   is known to be good, and keeps the lanes independent. It is cheap for MB-sized files. For
   GB-sized files, download once to staging and validate there.

3. **Independent days instead of a strict chain.** `max_active_runs=1` runs days in order, but
   `depends_on_past` is off, so a failed day does not block the next one. Each day reconciles on
   its own and a stuck day should not stop the following settlements. The cost is that a fixed
   day can finish after later days. If reconciliation carried items from one day to the next (late
   presentments), I would turn `depends_on_past` on for `reconcile`.
