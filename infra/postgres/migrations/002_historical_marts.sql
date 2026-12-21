CREATE TABLE analytics.mart_daily_demand (
    source_month TEXT NOT NULL,
    dimension_version TEXT NOT NULL,
    date_key INTEGER NOT NULL,
    trip_count BIGINT NOT NULL CHECK (trip_count >= 0),
    valid_duration_trip_count BIGINT NOT NULL CHECK (valid_duration_trip_count >= 0),
    unknown_duration_trip_count BIGINT NOT NULL CHECK (unknown_duration_trip_count >= 0),
    ambiguous_duration_trip_count BIGINT NOT NULL CHECK (ambiguous_duration_trip_count >= 0),
    warning_trip_count BIGINT NOT NULL CHECK (warning_trip_count >= 0),
    duration_seconds_sum NUMERIC(30,6) CHECK (duration_seconds_sum >= 0),
    average_duration_seconds NUMERIC(20,6) CHECK (average_duration_seconds >= 0),
    PRIMARY KEY (source_month, date_key),
    FOREIGN KEY (source_month, dimension_version) REFERENCES analytics.historical_publications(source_month, dimension_version),
    FOREIGN KEY (dimension_version, date_key) REFERENCES analytics.dim_date(dimension_version, date_key),
    CHECK (valid_duration_trip_count + unknown_duration_trip_count = trip_count),
    CHECK (ambiguous_duration_trip_count <= unknown_duration_trip_count),
    CHECK (warning_trip_count <= trip_count),
    CHECK (date_key / 100 = source_month::integer)
);

CREATE TABLE analytics.mart_hourly_demand (
    source_month TEXT NOT NULL,
    dimension_version TEXT NOT NULL,
    date_key INTEGER NOT NULL,
    trip_hour INTEGER NOT NULL CHECK (trip_hour BETWEEN 0 AND 23),
    trip_count BIGINT NOT NULL CHECK (trip_count >= 0),
    valid_duration_trip_count BIGINT NOT NULL CHECK (valid_duration_trip_count >= 0),
    unknown_duration_trip_count BIGINT NOT NULL CHECK (unknown_duration_trip_count >= 0),
    ambiguous_duration_trip_count BIGINT NOT NULL CHECK (ambiguous_duration_trip_count >= 0),
    warning_trip_count BIGINT NOT NULL CHECK (warning_trip_count >= 0),
    duration_seconds_sum NUMERIC(30,6) CHECK (duration_seconds_sum >= 0),
    average_duration_seconds NUMERIC(20,6) CHECK (average_duration_seconds >= 0),
    PRIMARY KEY (source_month, date_key, trip_hour),
    FOREIGN KEY (source_month, dimension_version) REFERENCES analytics.historical_publications(source_month, dimension_version),
    FOREIGN KEY (dimension_version, date_key) REFERENCES analytics.dim_date(dimension_version, date_key),
    CHECK (valid_duration_trip_count + unknown_duration_trip_count = trip_count),
    CHECK (ambiguous_duration_trip_count <= unknown_duration_trip_count),
    CHECK (warning_trip_count <= trip_count),
    CHECK (date_key / 100 = source_month::integer)
);

CREATE TABLE analytics.mart_bike_type_demand (
    source_month TEXT NOT NULL,
    dimension_version TEXT NOT NULL,
    bike_type_key INTEGER NOT NULL,
    trip_count BIGINT NOT NULL CHECK (trip_count >= 0),
    valid_duration_trip_count BIGINT NOT NULL CHECK (valid_duration_trip_count >= 0),
    unknown_duration_trip_count BIGINT NOT NULL CHECK (unknown_duration_trip_count >= 0),
    ambiguous_duration_trip_count BIGINT NOT NULL CHECK (ambiguous_duration_trip_count >= 0),
    warning_trip_count BIGINT NOT NULL CHECK (warning_trip_count >= 0),
    duration_seconds_sum NUMERIC(30,6) CHECK (duration_seconds_sum >= 0),
    average_duration_seconds NUMERIC(20,6) CHECK (average_duration_seconds >= 0),
    PRIMARY KEY (source_month, bike_type_key),
    FOREIGN KEY (source_month, dimension_version) REFERENCES analytics.historical_publications(source_month, dimension_version),
    FOREIGN KEY (dimension_version, bike_type_key) REFERENCES analytics.dim_bike_type(dimension_version, bike_type_key),
    CHECK (valid_duration_trip_count + unknown_duration_trip_count = trip_count),
    CHECK (ambiguous_duration_trip_count <= unknown_duration_trip_count),
    CHECK (warning_trip_count <= trip_count)
);

CREATE TABLE analytics.mart_membership_demand (
    source_month TEXT NOT NULL,
    dimension_version TEXT NOT NULL,
    membership_key INTEGER NOT NULL,
    trip_count BIGINT NOT NULL CHECK (trip_count >= 0),
    valid_duration_trip_count BIGINT NOT NULL CHECK (valid_duration_trip_count >= 0),
    unknown_duration_trip_count BIGINT NOT NULL CHECK (unknown_duration_trip_count >= 0),
    ambiguous_duration_trip_count BIGINT NOT NULL CHECK (ambiguous_duration_trip_count >= 0),
    warning_trip_count BIGINT NOT NULL CHECK (warning_trip_count >= 0),
    duration_seconds_sum NUMERIC(30,6) CHECK (duration_seconds_sum >= 0),
    average_duration_seconds NUMERIC(20,6) CHECK (average_duration_seconds >= 0),
    PRIMARY KEY (source_month, membership_key),
    FOREIGN KEY (source_month, dimension_version) REFERENCES analytics.historical_publications(source_month, dimension_version),
    FOREIGN KEY (dimension_version, membership_key) REFERENCES analytics.dim_membership(dimension_version, membership_key),
    CHECK (valid_duration_trip_count + unknown_duration_trip_count = trip_count),
    CHECK (ambiguous_duration_trip_count <= unknown_duration_trip_count),
    CHECK (warning_trip_count <= trip_count)
);

CREATE TABLE analytics.mart_route_performance (
    source_month TEXT NOT NULL,
    dimension_version TEXT NOT NULL,
    start_station_key TEXT NOT NULL,
    end_station_key TEXT NOT NULL,
    route_status TEXT NOT NULL,
    is_same_station BOOLEAN NOT NULL,
    trip_count BIGINT NOT NULL CHECK (trip_count >= 0),
    valid_duration_trip_count BIGINT NOT NULL CHECK (valid_duration_trip_count >= 0),
    unknown_duration_trip_count BIGINT NOT NULL CHECK (unknown_duration_trip_count >= 0),
    ambiguous_duration_trip_count BIGINT NOT NULL CHECK (ambiguous_duration_trip_count >= 0),
    warning_trip_count BIGINT NOT NULL CHECK (warning_trip_count >= 0),
    duration_seconds_sum NUMERIC(30,6) CHECK (duration_seconds_sum >= 0),
    average_duration_seconds NUMERIC(20,6) CHECK (average_duration_seconds >= 0),
    PRIMARY KEY (source_month, start_station_key, end_station_key),
    FOREIGN KEY (source_month, dimension_version) REFERENCES analytics.historical_publications(source_month, dimension_version),
    FOREIGN KEY (dimension_version, start_station_key) REFERENCES analytics.dim_station(dimension_version, station_key),
    FOREIGN KEY (dimension_version, end_station_key) REFERENCES analytics.dim_station(dimension_version, station_key),
    CHECK (valid_duration_trip_count + unknown_duration_trip_count = trip_count),
    CHECK (ambiguous_duration_trip_count <= unknown_duration_trip_count),
    CHECK (warning_trip_count <= trip_count)
);

CREATE TABLE analytics.mart_station_performance (
    source_month TEXT NOT NULL,
    dimension_version TEXT NOT NULL,
    station_key TEXT NOT NULL,

    departure_count BIGINT NOT NULL
        CHECK (departure_count >= 0),

    arrival_count BIGINT NOT NULL
        CHECK (arrival_count >= 0),

    total_station_activity BIGINT NOT NULL
        CHECK (total_station_activity >= 0),

    net_inflow BIGINT NOT NULL,

    PRIMARY KEY (source_month, station_key),

    FOREIGN KEY (source_month, dimension_version)
        REFERENCES analytics.historical_publications
        (source_month, dimension_version),

    FOREIGN KEY (dimension_version, station_key)
        REFERENCES analytics.dim_station
        (dimension_version, station_key),

    CHECK (
        total_station_activity = departure_count + arrival_count
    ),

    CHECK (
        net_inflow = arrival_count - departure_count
    )
);
