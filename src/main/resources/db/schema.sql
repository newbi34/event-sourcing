CREATE TABLE IF NOT EXISTS events (
    event_id UUID PRIMARY KEY,
    aggregate_id UUID NOT NULL,
    sequence_number BIGINT NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    version INTEGER NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    data JSONB NOT NULL,
    UNIQUE (aggregate_id, sequence_number)
);

DROP INDEX IF EXISTS idx_events_aggregate_id;

CREATE TABLE IF NOT EXISTS lazy_transformed_events (
    migration_id TEXT NOT NULL,
    event_id UUID NOT NULL,
    aggregate_id UUID NOT NULL,
    sequence_number BIGINT NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    version INTEGER NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    data JSONB NOT NULL,
    PRIMARY KEY (migration_id, event_id),
    UNIQUE (migration_id, aggregate_id, sequence_number)
);

CREATE TABLE IF NOT EXISTS lazy_transform_evidence (
    migration_id TEXT NOT NULL,
    aggregate_id UUID NOT NULL,
    version INTEGER NOT NULL CHECK (version > 0),
    source_sequence_number BIGINT NOT NULL CHECK (source_sequence_number > 0),
    PRIMARY KEY (migration_id, aggregate_id)
);
