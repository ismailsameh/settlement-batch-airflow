"""Acme Payments daily settlement batch.

Everything in this package except ``acme_settlement.orchestration`` is plain Python with no
Airflow imports: file format, validation, loading, reconciliation and reports can be unit-tested
and reused outside the scheduler. The DAG files in ``dags/`` only wire these steps together.
"""
