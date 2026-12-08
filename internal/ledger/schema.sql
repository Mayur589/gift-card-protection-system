CREATE TABLE IF NOT EXISTS ledger_identity (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    id uuid NOT NULL DEFAULT gen_random_uuid()
);
INSERT INTO ledger_identity DEFAULT VALUES ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS stores (
    id text PRIMARY KEY,
    zone text NOT NULL,
    closed_through date NOT NULL,
    position bigint NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS terminals (
    id text NOT NULL,
    incarnation text NOT NULL,
    store_id text NOT NULL REFERENCES stores,
    token_hash bytea NOT NULL UNIQUE,
    device_key bytea UNIQUE,
    active boolean NOT NULL DEFAULT true,
    revoked boolean NOT NULL DEFAULT false,
    PRIMARY KEY (id, incarnation)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_terminal ON terminals (id) WHERE active;

CREATE TABLE IF NOT EXISTS events (
    id text PRIMARY KEY,
    store_id text NOT NULL REFERENCES stores,
    terminal_id text NOT NULL,
    incarnation text NOT NULL,
    seq bigint,
    kind text NOT NULL,
    sale_id text,
    original_day date NOT NULL,
    body jsonb NOT NULL,
    FOREIGN KEY (terminal_id, incarnation) REFERENCES terminals,
    UNIQUE (terminal_id, incarnation, seq)
);
CREATE INDEX IF NOT EXISTS events_sale ON events (store_id, sale_id) WHERE sale_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS event_outcomes (
    event_id text PRIMARY KEY REFERENCES events,
    status text NOT NULL CHECK (status IN ('posted', 'pending', 'rejected')),
    reason text NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS sales (
    store_id text NOT NULL REFERENCES stores,
    id text NOT NULL REFERENCES events,
    currency text NOT NULL,
    remaining bigint NOT NULL CHECK (remaining >= 0),
    PRIMARY KEY (store_id, id)
);

CREATE TABLE IF NOT EXISTS cards (
    id text PRIMARY KEY,
    currency text NOT NULL,
    balance bigint NOT NULL,
    outstanding bigint NOT NULL DEFAULT 0 CHECK (outstanding >= 0),
    exposure_limit bigint NOT NULL CHECK (exposure_limit >= 0),
    CHECK (balance::numeric - outstanding >= -exposure_limit::numeric)
);
CREATE TABLE IF NOT EXISTS grants (
    id text PRIMARY KEY,
    card_id text NOT NULL REFERENCES cards,
    terminal_id text NOT NULL,
    incarnation text NOT NULL,
    granted bigint NOT NULL CHECK (granted > 0),
    settled bigint NOT NULL DEFAULT 0 CHECK (settled >= 0 AND settled <= granted),
    released boolean NOT NULL DEFAULT false,
    release_event text UNIQUE REFERENCES events,
    FOREIGN KEY (terminal_id, incarnation) REFERENCES terminals
);
CREATE INDEX IF NOT EXISTS grants_terminal ON grants (terminal_id, incarnation);
CREATE TABLE IF NOT EXISTS device_actions (
    terminal_id text NOT NULL,
    incarnation text NOT NULL,
    counter bigint NOT NULL CHECK (counter > 0),
    event_id text NOT NULL UNIQUE REFERENCES events,
    PRIMARY KEY (terminal_id, incarnation, counter),
    FOREIGN KEY (terminal_id, incarnation) REFERENCES terminals
);
CREATE TABLE IF NOT EXISTS loyalty (
    id text PRIMARY KEY,
    balance bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS deficits (
    event_id text PRIMARY KEY REFERENCES events,
    kind text NOT NULL CHECK (kind IN ('gift_card', 'loyalty')),
    account_id text NOT NULL,
    deficit bigint NOT NULL CHECK (deficit > 0)
);
CREATE TABLE IF NOT EXISTS postings (
    store_id text NOT NULL REFERENCES stores,
    position bigint NOT NULL,
    event_id text NOT NULL UNIQUE REFERENCES events,
    original_day date NOT NULL,
    posting_day date NOT NULL CHECK (posting_day >= original_day),
    currency text NOT NULL,
    sales bigint NOT NULL DEFAULT 0,
    tender bigint NOT NULL DEFAULT 0,
    liability bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (store_id, position)
);
CREATE INDEX IF NOT EXISTS postings_adjustments ON postings (store_id, posting_day, position)
    WHERE posting_day <> original_day;
CREATE TABLE IF NOT EXISTS daily_totals (
    store_id text NOT NULL REFERENCES stores,
    day date NOT NULL,
    currency text NOT NULL,
    sales bigint NOT NULL,
    tender bigint NOT NULL,
    liability bigint NOT NULL,
    PRIMARY KEY (store_id, day, currency)
);
CREATE TABLE IF NOT EXISTS closes (
    store_id text NOT NULL REFERENCES stores,
    day date NOT NULL,
    position bigint NOT NULL,
    totals jsonb NOT NULL,
    closed_at timestamptz NOT NULL,
    PRIMARY KEY (store_id, day)
);
CREATE TABLE IF NOT EXISTS outbox (
    store_id text NOT NULL,
    day date NOT NULL,
    delivered_at timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT '-infinity',
    PRIMARY KEY (store_id, day),
    FOREIGN KEY (store_id, day) REFERENCES closes
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (next_attempt_at, day, store_id) WHERE delivered_at IS NULL;

CREATE OR REPLACE FUNCTION protect_ledger_history() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger history is append-only';
END;
$$;
DROP TRIGGER IF EXISTS immutable_events ON events;
CREATE TRIGGER immutable_events BEFORE UPDATE OR DELETE OR TRUNCATE ON events
    FOR EACH STATEMENT EXECUTE FUNCTION protect_ledger_history();
DROP TRIGGER IF EXISTS immutable_postings ON postings;
CREATE TRIGGER immutable_postings BEFORE UPDATE OR DELETE OR TRUNCATE ON postings
    FOR EACH STATEMENT EXECUTE FUNCTION protect_ledger_history();
DROP TRIGGER IF EXISTS immutable_closes ON closes;
CREATE TRIGGER immutable_closes BEFORE UPDATE OR DELETE OR TRUNCATE ON closes
    FOR EACH STATEMENT EXECUTE FUNCTION protect_ledger_history();

CREATE TABLE IF NOT EXISTS authorizations (
    id text PRIMARY KEY,
    terminal_id text NOT NULL,
    incarnation text NOT NULL,
    request jsonb NOT NULL,
    status text NOT NULL CHECK (status IN ('declined', 'approved')),
    reason text NOT NULL DEFAULT '',
    FOREIGN KEY (terminal_id, incarnation) REFERENCES terminals
);
