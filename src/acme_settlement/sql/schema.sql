-- Settlement warehouse schema. Idempotent: the batch runs it before every load.

CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS settlement;

-- Acme's own record of every card transaction: the system of record that scheme files are
-- reconciled against. In production the card switch fills it; here the simulator does.
CREATE TABLE IF NOT EXISTS core.ledger_transactions (
    business_date date        NOT NULL,
    scheme        text        NOT NULL,
    txn_id        text        NOT NULL,
    merchant_id   text        NOT NULL,
    txn_type      text        NOT NULL CHECK (txn_type IN ('PURCHASE', 'REFUND')),
    amount_minor  bigint      NOT NULL CHECK (amount_minor > 0),
    currency      char(3)     NOT NULL,
    txn_ts        timestamptz NOT NULL,
    PRIMARY KEY (business_date, scheme, txn_id)
);

-- What each scheme says it settled. One LIST partition per business date, created by the batch.
CREATE TABLE IF NOT EXISTS settlement.scheme_transactions (
    business_date date        NOT NULL,
    scheme        text        NOT NULL,
    txn_id        text        NOT NULL,
    card_token    text        NOT NULL,
    merchant_id   text        NOT NULL,
    txn_type      text        NOT NULL,
    amount_minor  bigint      NOT NULL,
    currency      char(3)     NOT NULL,
    txn_ts        timestamptz NOT NULL,
    source_file   text        NOT NULL,
    source_sha256 char(64)    NOT NULL,
    loaded_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (business_date, scheme, txn_id)
) PARTITION BY LIST (business_date);

-- Audit trail: which exact file (by SHA-256) was loaded for each scheme and day.
CREATE TABLE IF NOT EXISTS settlement.file_receipts (
    business_date      date        NOT NULL,
    scheme             text        NOT NULL,
    file_name          text        NOT NULL,
    sha256             char(64)    NOT NULL,
    record_count       integer     NOT NULL,
    total_amount_minor bigint      NOT NULL,
    loaded_rows        integer     NOT NULL,
    loaded_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (business_date, scheme)
);

CREATE TABLE IF NOT EXISTS settlement.recon_breaks (
    business_date       date   NOT NULL,
    scheme              text   NOT NULL,
    txn_id              text   NOT NULL,
    break_type          text   NOT NULL,
    ledger_amount_minor bigint,
    scheme_amount_minor bigint,
    PRIMARY KEY (business_date, scheme, txn_id)
);

CREATE TABLE IF NOT EXISTS settlement.recon_summary (
    business_date            date        NOT NULL,
    scheme                   text        NOT NULL,
    ledger_count             integer     NOT NULL,
    ledger_amount_minor      bigint      NOT NULL,
    scheme_count             integer     NOT NULL,
    scheme_amount_minor      bigint      NOT NULL,
    matched_count            integer     NOT NULL,
    matched_amount_minor     bigint      NOT NULL,
    missing_in_scheme_count  integer     NOT NULL,
    missing_in_ledger_count  integer     NOT NULL,
    amount_mismatch_count    integer     NOT NULL,
    attribute_mismatch_count integer     NOT NULL,
    net_settlement_minor     bigint      NOT NULL,
    reconciled_at            timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (business_date, scheme)
);

-- The matching rules, in one place: every ledger and scheme transaction of a business date,
-- joined on (scheme, txn_id) and classified.
CREATE OR REPLACE FUNCTION settlement.recon_status(p_business_date date)
RETURNS TABLE (
    scheme              text,
    txn_id              text,
    status              text,
    ledger_amount_minor bigint,
    scheme_amount_minor bigint,
    scheme_txn_type     text
)
LANGUAGE sql
STABLE
AS $$
    SELECT
        COALESCE(l.scheme, s.scheme),
        COALESCE(l.txn_id, s.txn_id),
        CASE
            WHEN s.txn_id IS NULL THEN 'MISSING_IN_SCHEME'
            WHEN l.txn_id IS NULL THEN 'MISSING_IN_LEDGER'
            WHEN l.amount_minor <> s.amount_minor THEN 'AMOUNT_MISMATCH'
            WHEN l.txn_type <> s.txn_type OR l.currency <> s.currency THEN 'ATTRIBUTE_MISMATCH'
            ELSE 'MATCHED'
        END,
        l.amount_minor,
        s.amount_minor,
        s.txn_type
    FROM (SELECT * FROM core.ledger_transactions WHERE business_date = p_business_date) AS l
    FULL OUTER JOIN (
        SELECT * FROM settlement.scheme_transactions WHERE business_date = p_business_date
    ) AS s
        ON s.scheme = l.scheme AND s.txn_id = l.txn_id
$$;
