CREATE TABLE IF NOT EXISTS alerts (
    txn_id         text PRIMARY KEY,               -- makes redelivery harmless
    card_token     text        NOT NULL,
    merchant_id    text        NOT NULL,
    amount_minor   bigint      NOT NULL CHECK (amount_minor > 0),
    decision       text        NOT NULL CHECK (decision IN ('REVIEW', 'BLOCK')),
    score          int         NOT NULL,
    reasons        text[]      NOT NULL,
    rules_version  int         NOT NULL,
    event_time     timestamptz NOT NULL,
    detected_at    timestamptz NOT NULL,
    stored_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS alerts_card_time ON alerts (card_token, event_time DESC);
CREATE INDEX IF NOT EXISTS alerts_time ON alerts USING brin (event_time);
