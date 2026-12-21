CREATE INDEX idx_route_month_top_known
ON analytics.mart_route_performance (
    source_month,
    trip_count DESC
)
WHERE route_status = 'KNOWN_STATIONS';


CREATE INDEX idx_route_month_destination_trips
ON analytics.mart_route_performance (
    source_month,
    end_station_key,
    trip_count DESC
);
