from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)


TRIP_COLUMNS = [
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual"
]


BRONZE_TRIP_SCHEMA = StructType([
    StructField(column, StringType(), True)
    for column in TRIP_COLUMNS
])
