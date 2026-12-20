# Gold Layer Dimensional Data Model

## Objective

Transform validated Silver trip records into business-ready
dimensional tables and analytical marts.

The Gold layer uses a star schema implemented with Apache
Spark and partitioned Parquet datasets.

## Fact Table

Table: fact_trips

Grain: One record per accepted historical bicycle ride.

Primary key:
- ride_id

Foreign keys:
- date_key
- start_station_key
- end_station_key
- bike_type_key
- membership_key

Measures and analytical attributes:
- duration_seconds
- trip_hour
- duration_status
- quality_status
- started_at_local
- ended_at_local
- started_at_utc
- ended_at_utc

Lineage:
- source_month
- source_file

The date key represents the local trip start date.

## Date Dimension

Table: dim_date

Grain: One record per calendar date.

Primary key:
- date_key (integer in YYYYMMDD format)

Attributes:
- full_date
- year
- quarter
- month
- month_name
- day_of_month
- day_of_week
- day_name
- is_weekend

Day-of-week numbering follows ISO conventions:
Monday = 1 and Sunday = 7.

The dimension covers complete configured source months.

## Station Dimension

Table: dim_station

Grain: One record per distinct historical station identity,
plus one unknown station record.

Primary key:
- station_key

Natural key:
- station_id

Station keys are deterministic SHA-256 values derived from
the source system namespace and normalized station ID.

Station identifiers remain strings.

The reserved UNKNOWN key represents missing station IDs.

Historical station attributes are derived from observed
trip records using deterministic selection rules.

GBFS enrichment uses historical station IDs matched
against the GBFS short_name field.

The GBFS station UUID is an enrichment attribute rather
than a replacement for historical station identifiers.

Unmatched historical stations are retained.

GBFS metadata describes the available snapshot and does
not represent historical point-in-time station attributes.

The initial dimension uses Type 1 semantics. Historical
attribute versioning through SCD Type 2 is not implemented.

## Bicycle Type Dimension

Table: dim_bike_type

Grain: One record per bicycle category.

Primary key:
- bike_type_key

Supported categories:
- classic_bike
- electric_bike
- docked_bike

Keys:
- 0: unknown
- 1: classic_bike
- 2: electric_bike
- 3: docked_bike

## Membership Dimension

Table: dim_membership

Grain: One record per membership category.

Primary key:
- membership_key

Keys:
- 0: unknown
- 1: member
- 2: casual

## Analytical Marts

Implemented marts:
- Daily trip demand
- Hourly trip demand
- Station performance
- Route performance
- Bicycle type utilization
- Membership analysis

Trip counts include all accepted records.

Duration-based metrics exclude records with unknown
or invalid durations and report their valid denominator.

Metrics use the New York local trip start date and hour.

Repeated DST hours are combined for local-hour analysis
unless an unambiguous UTC timestamp is required.

## Incremental Processing

Fact and analytical mart partitions are organized by
source month.

Dimension keys remain stable across executions.

Shared dimensions may be refreshed as new source
months become available.

Previously published fact partitions must not be
silently overwritten during incremental processing.

Execution is sequential and uses staged publication,
validation manifests and pipeline audit records.

Local Parquet storage does not provide multi-table
transaction guarantees.

## Data Quality Requirements

- Unique ride identifiers.
- Unique dimension primary keys.
- Valid fact-to-dimension foreign keys.
- No unintended join multiplication.
- Silver-to-Gold record reconciliation.
- Preservation of nullable ambiguous durations.
- Correct station identity mapping.
- Consistent monthly partition boundaries.
- Replay-safe incremental execution.

## Validated Source Baseline

Historical source records: 8,818,083.
Globally unique ride IDs: 8,818,083.
Records with quality warnings: 40,852.
Records with ambiguous duration: 10,349.

These metrics describe validated Silver source data.
Gold implementation and reconciliation results are documented below.

## Current Scope

Gold processing uses local Spark and Parquet storage.

Actual Azure cloud deployment and distributed
multi-table transactions are outside the current scope.

## Implemented Components

| Module | Responsibility |
|---|---|
| read_silver.py | Silver manifest and checksum validation |
| dim_date.py | Complete calendar dimension |
| dim_station.py | Historical station identity and GBFS enrichment |
| dim_bike_type.py | Stable bicycle category keys |
| dim_membership.py | Stable membership category keys |
| fact_trips.py | Fact transformation and foreign key validation |
| analytical_marts.py | Six analytical marts |
| gold_storage.py | Fingerprints, checksums and storage safeguards |
| build_dimensions.py | Immutable dimension publication |
| validate_marts.py | Persisted mart reconciliation |
| run_gold.py | Incremental execution and auditing |
| reconcile_gold.py | Independent global reconciliation |

## Validated Gold Results

| Metric | October 2026 | November 2026 | Total |
|---|---:|---:|---:|
| Fact records | 5,088,365 | 3,729,718 | 8,818,083 |
| Daily mart records | 31 | 30 | 61 |
| Hourly mart records | 744 | 720 | 1,464 |
| Route mart records | 740,984 | 623,428 | 1,364,412 |
| Station mart records | 2,443 | 2,449 | 4,892 |
| Bicycle demand records | 2 | 2 | 4 |
| Membership demand records | 2 | 2 | 4 |

All 8,818,083 accepted Silver ride identifiers were
independently matched to Gold fact identifiers.

- Duplicate ride IDs: 0.
- Missing Gold ride IDs: 0.
- Unexpected Gold ride IDs: 0.
- Source month mismatches: 0.
- Orphan fact foreign keys: 0.
- Record reconciliation difference: 0.
- Quality warning records preserved: 40,852.
- Ambiguous duration records preserved: 10,349.

## Station Identity Reconciliation

The combined historical station dimension contains:

- Known historical stations: 2,472.
- Historical stations matched to GBFS: 2,451.
- Unmatched historical stations: 21.
- Unknown station dimension records: 1.
- Total station dimension records: 2,473.
- GBFS mapping coverage: 99.15%.
- Station endpoint observations: 17,636,166.
- Missing start station observations: 4,735.
- Missing end station observations: 26,596.

Historical station names and coordinate pairs are selected
independently using the latest available non-null local
observations and deterministic tie-breaking.

GBFS enrichment is retained in separate snapshot-specific
attributes. It is not treated as historical point-in-time
station metadata.

## Analytical Business Insights

| Metric | October 2026 | November 2026 |
|---|---:|---:|
| Monthly trips | 5,088,365 | 3,729,718 |
| Average valid ride duration (minutes) | 12.99 | 12.25 |
| Busiest date | October 3 | November 4 |
| Busiest date trip count | 198,878 | 178,213 |
| Busiest individual hourly bucket | 17:00 | 17:00 |
| Classic bicycle trips | 1,345,853 | 985,568 |
| Electric bicycle trips | 3,742,512 | 2,744,150 |
| Member trips | 4,181,201 | 3,141,537 |
| Casual trips | 907,164 | 588,181 |

Monthly trip volume decreased by approximately 26.7 percent
between October and November.

Electric bicycles represented approximately 73.6 percent
of historical trips.

These results are descriptive observations and do not
establish causal explanations for changes in demand.

## Analytical Mart Semantics

Daily and hourly demand marts include complete reporting
calendar buckets, including periods with zero trips.

Route performance is directional. Unknown endpoints remain
in the dataset so that trip totals reconcile.

Station activity equals departure count plus arrival count.
Net inflow represents observed trip movements, not actual
inventory changes or operator rebalancing.

Category marts describe bicycle and membership demand,
not fleet utilization rates.

Duration averages use valid-duration counts as denominators
and are calculated from additive duration sums.

Local wall-clock hourly buckets combine repeated DST hours.

## Publication Architecture

The final implementation uses the following layout:

    gold/
        dimensions/
            version=<input_fingerprint>/
                dim_date/
                dim_station/
                dim_bike_type/
                dim_membership/
                _manifest.json
        publications/
            source_month=YYYYMM/
                facts/
                    fact_trips/
                marts/
                    mart_daily_demand/
                    mart_hourly_demand/
                    mart_route_performance/
                    mart_station_performance/
                    mart_bike_type_demand/
                    mart_membership_demand/
                _manifest.json
    audit/
        gold/
        gold_reconciliation/

Each monthly publication references an immutable dimension
version. Dimension versions are derived from source manifest
checksums, the GBFS snapshot checksum and configuration.

The October dimension version covers October historical
records. The November version covers both configured months.

Fact and mart datasets are staged and validated together
before publishing the monthly directory using a local
filesystem rename.

Existing publications are verified and skipped rather than
silently overwritten.

## Incremental Execution Results

- October baseline publication: PASSED.
- November incremental publication: PASSED.
- October replay: SKIPPED successfully.
- November replay: SKIPPED successfully.
- October manifest and dimension preservation: PASSED.
- Independent global reconciliation: PASSED.

Four successful Gold execution audits were generated.

The combined monthly Gold publications occupy approximately
575 MiB, excluding dimension versions and execution audits.

## Execution Instructions

Configure the local data root and activate the Python
virtual environment before execution.

Baseline:

    python -m src.modeling.run_gold --month 202610

Incremental:

    python -m src.modeling.run_gold --month 202611

Independent reconciliation:

    python -m src.modeling.reconcile_gold --through-month 202611

Automated Gold tests:

    python -m unittest discover -s tests -p "test_gold_modeling.py" -v

Complete regression suite:

    python -m unittest discover -s tests -v

## Automated Testing Results

- Gold synthetic tests: 19 passed, 0 failed.
- Complete project regression: 61 passed, 0 failed.

Coverage includes calendar generation, station identity,
surrogate keys, fact reconciliation, orphan foreign keys,
category demand, route flows, checksum tampering, inventory
validation, disk capacity safeguards and controlled failures.

Full-scale successful pipeline execution was validated
separately using real historical data.

Non-fatal Python socket ResourceWarnings were observed
during Spark tests. All tests completed successfully.

## Implementation Limitations

The current Gold layer uses local Parquet storage and
sequential execution.

Local publication does not provide distributed transactions
or concurrent writer coordination.

Type 1 dimension attributes are versioned by publication,
but row-level SCD Type 2 historical validity is not implemented.

Independent reconciliation verifies dataset identities,
integrity, foreign keys, grain uniqueness and aggregate
measures. It does not independently recompute every field
and every individual analytical group.

Changed inputs require explicit versioning or a controlled
reprocessing strategy. Existing immutable monthly
publications are not automatically overwritten.

Actual Azure cloud deployment and Gold blob uploads have
not been implemented. Azure-compatible storage integration
was previously validated locally using Azurite.

Generated datasets and execution artifacts remain outside
the Git repository.
