-- Control totals per scheme for one business date.
-- Net settlement is what the scheme pays Acme: purchases minus refunds, as reported by the scheme.
INSERT INTO settlement.recon_summary (
    business_date, scheme,
    ledger_count, ledger_amount_minor,
    scheme_count, scheme_amount_minor,
    matched_count, matched_amount_minor,
    missing_in_scheme_count, missing_in_ledger_count,
    amount_mismatch_count, attribute_mismatch_count,
    net_settlement_minor
)
SELECT
    %(business_date)s,
    scheme,
    COUNT(ledger_amount_minor),
    COALESCE(SUM(ledger_amount_minor), 0),
    COUNT(scheme_amount_minor),
    COALESCE(SUM(scheme_amount_minor), 0),
    COUNT(*) FILTER (WHERE status = 'MATCHED'),
    COALESCE(SUM(scheme_amount_minor) FILTER (WHERE status = 'MATCHED'), 0),
    COUNT(*) FILTER (WHERE status = 'MISSING_IN_SCHEME'),
    COUNT(*) FILTER (WHERE status = 'MISSING_IN_LEDGER'),
    COUNT(*) FILTER (WHERE status = 'AMOUNT_MISMATCH'),
    COUNT(*) FILTER (WHERE status = 'ATTRIBUTE_MISMATCH'),
    COALESCE(
        SUM(CASE WHEN scheme_txn_type = 'REFUND' THEN -scheme_amount_minor ELSE scheme_amount_minor END),
        0
    )
FROM settlement.recon_status(%(business_date)s)
GROUP BY scheme
