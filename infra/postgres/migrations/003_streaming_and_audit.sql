CREATE TABLE streaming.availability_source (
    source_name TEXT PRIMARY KEY
        CHECK (source_name = 'station_availability'),

    query_id UUID NOT NULL UNIQUE,

    policy_sha256 TEXT NOT NULL
        CHECK (policy_sha256 ~ '^[0-9a-f]{64}$'),

    registered_at_utc TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE streaming.station_availability (
    station_id TEXT NOT NULL CHECK (length(station_id) > 0),

    source_query_id UUID NOT NULL
        REFERENCES streaming.availability_source(query_id),

    batch_id INTEGER NOT NULL CHECK (batch_id >= 0),

    window_start_utc TIMESTAMPTZ NOT NULL,
    window_end_utc TIMESTAMPTZ NOT NULL,
    latest_observation_utc TIMESTAMPTZ NOT NULL,

    total_observations BIGINT NOT NULL CHECK (total_observations >= 0),
    fresh_observations BIGINT NOT NULL CHECK (fresh_observations >= 0),
    non_fresh_observations BIGINT NOT NULL CHECK (non_fresh_observations >= 0),

    rentable_observations BIGINT NOT NULL CHECK (rentable_observations >= 0),
    returnable_observations BIGINT NOT NULL CHECK (returnable_observations >= 0),

    bike_shortage_observations BIGINT NOT NULL CHECK (bike_shortage_observations >= 0),
    dock_shortage_observations BIGINT NOT NULL CHECK (dock_shortage_observations >= 0),

    avg_available_bikes DOUBLE PRECISION CHECK (avg_available_bikes >= 0),
    avg_available_docks DOUBLE PRECISION CHECK (avg_available_docks >= 0),

    min_available_bikes BIGINT CHECK (min_available_bikes >= 0),
    max_available_bikes BIGINT CHECK (max_available_bikes >= 0),
    min_available_docks BIGINT CHECK (min_available_docks >= 0),
    max_available_docks BIGINT CHECK (max_available_docks >= 0),

    bike_shortage_rate DOUBLE PRECISION CHECK (bike_shortage_rate BETWEEN 0 AND 1),
    dock_shortage_rate DOUBLE PRECISION CHECK (dock_shortage_rate BETWEEN 0 AND 1),

    PRIMARY KEY (station_id, window_start_utc),

    CHECK (window_end_utc = window_start_utc + INTERVAL '5 minutes'),

    CHECK (total_observations = fresh_observations + non_fresh_observations),

    CHECK (rentable_observations <= fresh_observations),
    CHECK (returnable_observations <= fresh_observations),

    CHECK (bike_shortage_observations <= rentable_observations),
    CHECK (dock_shortage_observations <= returnable_observations),

    CHECK (min_available_bikes <= max_available_bikes),
    CHECK (min_available_docks <= max_available_docks)
);

CREATE TABLE ops.load_audit (
    run_id UUID PRIMARY KEY,

    pipeline TEXT NOT NULL,

    source_month TEXT
        CHECK (source_month ~ '^[0-9]{4}(0[1-9]|1[0-2])$'),

    source_manifest_sha256 TEXT
        CHECK (source_manifest_sha256 ~ '^[0-9a-f]{64}$'),

    status TEXT NOT NULL
        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED', 'SKIPPED')),

    started_at_utc TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at_utc TIMESTAMPTZ,

    expected_rows BIGINT CHECK (expected_rows >= 0),
    loaded_rows BIGINT CHECK (loaded_rows >= 0),

    error_type TEXT,
    error_message TEXT,

    details JSONB NOT NULL DEFAULT '{}'::jsonb,

    CHECK (completed_at_utc >= started_at_utc),

    CHECK (
        (status = 'RUNNING' AND completed_at_utc IS NULL)
        OR
        (status <> 'RUNNING' AND completed_at_utc IS NOT NULL)
    )
);
