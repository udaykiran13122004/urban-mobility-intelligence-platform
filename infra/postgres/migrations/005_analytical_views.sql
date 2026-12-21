CREATE VIEW analytics.v_daily_demand AS
SELECT
    m.*,
    d.full_date,
    d.day_of_week,
    d.day_name,
    d.is_weekend
FROM analytics.mart_daily_demand m
JOIN analytics.dim_date d
    ON m.dimension_version = d.dimension_version
   AND m.date_key = d.date_key;


CREATE VIEW analytics.v_hourly_demand AS
SELECT
    m.*,
    d.full_date,
    d.day_of_week,
    d.day_name,
    d.is_weekend
FROM analytics.mart_hourly_demand m
JOIN analytics.dim_date d
    ON m.dimension_version = d.dimension_version
   AND m.date_key = d.date_key;


CREATE VIEW analytics.v_monthly_demand AS
SELECT
    source_month,
    dimension_version,
    SUM(trip_count) AS trip_count,
    SUM(valid_duration_trip_count) AS valid_duration_trip_count,
    SUM(unknown_duration_trip_count) AS unknown_duration_trip_count,
    SUM(ambiguous_duration_trip_count) AS ambiguous_duration_trip_count,
    SUM(warning_trip_count) AS warning_trip_count,
    SUM(duration_seconds_sum) AS duration_seconds_sum,
    ROUND(
        SUM(duration_seconds_sum)
        / NULLIF(SUM(valid_duration_trip_count), 0),
        6
    ) AS average_duration_seconds
FROM analytics.mart_daily_demand
GROUP BY source_month, dimension_version;

CREATE VIEW analytics.v_bike_type_demand AS
SELECT
    m.*,
    d.rideable_type
FROM analytics.mart_bike_type_demand m
JOIN analytics.dim_bike_type d
    ON m.dimension_version = d.dimension_version
   AND m.bike_type_key = d.bike_type_key;


CREATE VIEW analytics.v_membership_demand AS
SELECT
    m.*,
    d.member_casual
FROM analytics.mart_membership_demand m
JOIN analytics.dim_membership d
    ON m.dimension_version = d.dimension_version
   AND m.membership_key = d.membership_key;

CREATE VIEW analytics.v_station_performance AS
SELECT
    m.*,
    s.station_id,
    s.station_name,
    s.historical_latitude,
    s.historical_longitude,
    s.gbfs_station_uuid,
    s.gbfs_match_status
FROM analytics.mart_station_performance m
JOIN analytics.dim_station s
    ON m.dimension_version = s.dimension_version
   AND m.station_key = s.station_key;


CREATE VIEW analytics.v_route_performance AS
SELECT
    m.*,
    s.station_id AS start_station_id,
    s.station_name AS start_station_name,
    e.station_id AS end_station_id,
    e.station_name AS end_station_name
FROM analytics.mart_route_performance m
JOIN analytics.dim_station s
    ON m.dimension_version = s.dimension_version
   AND m.start_station_key = s.station_key
JOIN analytics.dim_station e
    ON m.dimension_version = e.dimension_version
   AND m.end_station_key = e.station_key;

CREATE UNIQUE INDEX uq_dim_station_version_gbfs_uuid
ON analytics.dim_station (
    dimension_version,
    gbfs_station_uuid
)
WHERE gbfs_station_uuid IS NOT NULL;


CREATE VIEW streaming.v_station_availability AS
SELECT
    a.*,
    p.dimension_version AS enrichment_dimension_version,
    s.station_key AS historical_station_key,
    s.station_id AS historical_station_id,
    s.gbfs_station_name AS station_name,
    s.gbfs_latitude AS latitude,
    s.gbfs_longitude AS longitude,
    s.gbfs_capacity AS capacity,
    s.gbfs_snapshot_at_utc,
    a.bike_shortage_rate * 100 AS bike_shortage_pct,
    a.dock_shortage_rate * 100 AS dock_shortage_pct
FROM streaming.station_availability a
LEFT JOIN (
    SELECT dimension_version
    FROM analytics.historical_publications
    ORDER BY source_month DESC
    LIMIT 1
) p ON TRUE
LEFT JOIN analytics.dim_station s
    ON p.dimension_version = s.dimension_version
   AND a.station_id = s.gbfs_station_uuid;


CREATE VIEW streaming.v_latest_station_availability AS
SELECT DISTINCT ON (station_id)
    *
FROM streaming.v_station_availability
ORDER BY station_id, window_start_utc DESC;
