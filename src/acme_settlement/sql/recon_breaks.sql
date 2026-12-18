-- Every transaction that does not match one-to-one between Acme's ledger and a scheme file.
INSERT INTO settlement.recon_breaks
    (business_date, scheme, txn_id, break_type, ledger_amount_minor, scheme_amount_minor)
SELECT
    %(business_date)s,
    scheme,
    txn_id,
    status,
    ledger_amount_minor,
    scheme_amount_minor
FROM settlement.recon_status(%(business_date)s)
WHERE status <> 'MATCHED'
