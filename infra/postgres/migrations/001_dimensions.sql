CREATE TABLE analytics.dimension_versions (
    dimension_version TEXT PRIMARY KEY
        CHECK (dimension_version ~ '^[0-9a-f]{64}$'),

    manifest_sha256 TEXT NOT NULL
        CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),

    registered_at_utc TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE analytics.historical_publications (
    source_month TEXT PRIMARY KEY
        CHECK (source_month ~ '^[0-9]{4}(0[1-9]|1[0-2])$'),

    dimension_version TEXT NOT NULL
        REFERENCES analytics.dimension_versions(dimension_version),

    manifest_sha256 TEXT NOT NULL
        CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),

    source_trip_count BIGINT NOT NULL
        CHECK (source_trip_count >= 0),

    loaded_at_utc TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (source_month, dimension_version)
);

CREATE TABLE analytics.dim_date (
    dimension_version TEXT NOT NULL
        REFERENCES analytics.dimension_versions(dimension_version),

    date_key INTEGER NOT NULL,
    full_date DATE NOT NULL,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month INTEGER NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name TEXT NOT NULL,
    day_of_month INTEGER NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    day_of_week INTEGER NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    day_name TEXT NOT NULL,
    is_weekend BOOLEAN NOT NULL,

    PRIMARY KEY (dimension_version, date_key),
    UNIQUE (dimension_version, full_date)
);

CREATE TABLE analytics.dim_bike_type (
    dimension_version TEXT NOT NULL
        REFERENCES analytics.dimension_versions(dimension_version),

    bike_type_key INTEGER NOT NULL CHECK (bike_type_key >= 0),
    rideable_type TEXT NOT NULL,

    PRIMARY KEY (dimension_version, bike_type_key),
    UNIQUE (dimension_version, rideable_type)
);

CREATE TABLE analytics.dim_membership (
    dimension_version TEXT NOT NULL
        REFERENCES analytics.dimension_versions(dimension_version),

    membership_key INTEGER NOT NULL CHECK (membership_key >= 0),
    member_casual TEXT NOT NULL,

    PRIMARY KEY (dimension_version, membership_key),
    UNIQUE (dimension_version, member_casual)
);

CREATE TABLE analytics.dim_station (
    dimension_version TEXT NOT NULL
        REFERENCES analytics.dimension_versions(dimension_version),

    station_key TEXT NOT NULL
        CHECK (
            station_key = 'UNKNOWN'
            OR station_key ~ '^[0-9a-f]{64}$'
        ),

    station_id TEXT,
    station_name TEXT,

    historical_latitude DOUBLE PRECISION
        CHECK (historical_latitude BETWEEN -90 AND 90),

    historical_longitude DOUBLE PRECISION
        CHECK (historical_longitude BETWEEN -180 AND 180),

    first_observed_local TIMESTAMP WITHOUT TIME ZONE,
    last_observed_local TIMESTAMP WITHOUT TIME ZONE,

    endpoint_observations BIGINT
        CHECK (endpoint_observations >= 0),

    gbfs_station_uuid TEXT,
    gbfs_station_name TEXT,

    gbfs_latitude DOUBLE PRECISION
        CHECK (gbfs_latitude BETWEEN -90 AND 90),

    gbfs_longitude DOUBLE PRECISION
        CHECK (gbfs_longitude BETWEEN -180 AND 180),

    gbfs_capacity INTEGER
        CHECK (gbfs_capacity >= 0),

    gbfs_snapshot_at_utc TEXT,
    gbfs_match_status TEXT,

    PRIMARY KEY (dimension_version, station_key),

    CHECK (last_observed_local >= first_observed_local)
);
