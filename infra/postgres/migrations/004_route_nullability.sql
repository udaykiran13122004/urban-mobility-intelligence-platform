ALTER TABLE analytics.mart_route_performance
    ALTER COLUMN is_same_station DROP NOT NULL;

ALTER TABLE analytics.mart_route_performance
    ADD CONSTRAINT route_same_station_consistency
    CHECK (
        CASE
            WHEN start_station_key = 'UNKNOWN'
              OR end_station_key = 'UNKNOWN'
            THEN is_same_station IS NULL

            ELSE is_same_station IS NOT DISTINCT FROM
                (start_station_key = end_station_key)
        END
    );
