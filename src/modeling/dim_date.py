from calendar import monthrange
from datetime import date

from pyspark.sql import functions as F

from src.ingestion.download_trips import validate_month


def build_date_dimension(spark, months):
    """Generate one calendar record per configured date."""

    periods = []

    for month in sorted(set(months)):

        validate_month(month)

        year = int(month[:4])
        month_number = int(month[4:])

        last_day = monthrange(year, month_number)[1]

        periods.append((
            date(year, month_number, 1),
            date(year, month_number, last_day)
        ))

    if not periods:
        raise ValueError("At least one source month is required")

    ranges = spark.createDataFrame(
        periods,
        "month_start date, month_end date"
    )

    dates = ranges.select(
        F.explode(
            F.sequence("month_start", "month_end")
        ).alias("full_date")
    )

    dimension = dates.select(
        F.date_format(
            "full_date", "yyyyMMdd"
        ).cast("int").alias("date_key"),

        F.col("full_date"),

        F.year("full_date").alias("year"),

        F.quarter("full_date").alias("quarter"),

        F.month("full_date").alias("month"),

        F.date_format(
            "full_date", "MMMM"
        ).alias("month_name"),

        F.dayofmonth("full_date").alias("day_of_month"),

        (
            (F.dayofweek("full_date") + 5) % 7 + 1
        ).alias("day_of_week"),

        F.date_format(
            "full_date", "EEEE"
        ).alias("day_name")
    )

    dimension = dimension.withColumn(
        "is_weekend",
        F.col("day_of_week") >= 6
    )

    return dimension
