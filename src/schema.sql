CREATE TABLE IF NOT EXISTS drift_events (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    app text NOT NULL,
    mutation uuid NOT NULL,
    collection text NOT NULL,
    record uuid NOT NULL,
    accepted boolean NOT NULL,
    payload text NOT NULL,
    UNIQUE (app, mutation)
);
CREATE INDEX IF NOT EXISTS drift_feed ON drift_events(app, seq);
CREATE INDEX IF NOT EXISTS drift_heads ON drift_events(app, collection, record, seq DESC) WHERE accepted;
ALTER TABLE drift_events ADD COLUMN IF NOT EXISTS device text;
ALTER TABLE drift_events ADD COLUMN IF NOT EXISTS fingerprint bytea;
CREATE INDEX IF NOT EXISTS drift_collection_feed ON drift_events(app, collection, seq);
