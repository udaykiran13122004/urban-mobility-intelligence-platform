# Urban Mobility Data Contracts

## 1. Data Sources

| Source | Format | Processing |
|---|---|---|
| Citi Bike historical trips | CSV inside ZIP | Batch |
| GBFS station information | JSON | Reference |
| GBFS station status | JSON | Near-real-time |

Official source:
https://citibikenyc.com/system-data

GBFS discovery:
https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json

## 2. Historical Trip Schema

Grain: one source ride record.
Candidate primary key: ride_id, pending uniqueness validation.

| Column | Target Data Type |
|---|---|
| ride_id | String |
| rideable_type | String |
| started_at | Timestamp |
| ended_at | Timestamp |
| start_station_name | String |
| start_station_id | String |
| end_station_name | String |
| end_station_id | String |
| start_lat | Double |
| start_lng | Double |
| end_lat | Double |
| end_lng | Double |
| member_casual | String |

Source timestamp timezone must be verified before UTC conversion.

## 3. Station Information Schema

Grain: one station per source snapshot.
Key: station_id.

| Field | Target Data Type |
|---|---|
| station_id | String |
| name | String |
| short_name | String |
| lon | Double |
| lat | Double |
| region_id | String |
| capacity | Integer |
| rental_uris | Nested object |
| is_charging | Boolean |

## 4. Station Status Schema

Grain: one station per collected snapshot.

| Field | Target Data Type |
|---|---|
| station_id | String |
| num_bikes_available | Integer |
| num_bikes_disabled | Integer |
| num_docks_available | Integer |
| num_docks_disabled | Integer |
| is_installed | Boolean |
| is_renting | Boolean |
| is_returning | Boolean |
| last_reported | Long |
| vehicle_types_available | Array of objects |
| num_ebikes_available | Integer |

Ingestion will also capture source update time
and collection time.

## 5. Cross-Source Relationships

- Historical start_station_id joins station short_name.
- Historical end_station_id joins station short_name.
- Station status station_id joins information station_id.
- Station identifiers must remain strings.
- Historical enrichment uses left joins.
- Unmatched historical station codes are retained.
- Current station metadata must not be represented
  as historical point-in-time metadata.

## 6. Validated Source Snapshot

Historical period: October 2026.
GBFS snapshot: December 19, 2026 (UTC).
GBFS version: 2.3.

| Metric | Observed Value |
|---|---:|
| Historical CSV files | 4 |
| Historical columns | 13 |
| Historical records | 5088365 |
| Station information records | 2521 |
| Station status records | 2521 |
| Matching GBFS station IDs | 2521 |
| Unmatched GBFS station IDs | 0 |
| Distinct historical station codes | 2442 |
| Matching historical station codes | 2421 |
| Unmatched historical station codes | 21 |
| Historical station code match rate | 99.14% |
| Missing start station IDs | 2879 |
| Missing end station IDs | 14317 |
| Duplicate live short codes | 0 |

The match rate measures distinct station codes,
not historical trip-level join coverage.

## 7. Proposed Data Quality Rules

- Validate required fields and expected schemas.
- Validate ride ID uniqueness before deduplication.
- Validate timestamp parsing and trip duration.
- Preserve raw records for reconciliation.
- Track missing station identifiers.
- Prevent duplicate station dimension join keys.
- Validate geographic coordinate ranges.
- Validate non-negative availability counts.
- Distinguish inactive stations from bicycle shortages.
- Flag stale or anomalous station timestamps.
- Monitor GBFS schema changes and source freshness.
- Maintain ingestion and validation audit records.

These rules are proposed pipeline requirements,
not implemented quality tests.

## 8. Data Handling

Raw source datasets are stored outside Git.
Source code, configurations and aggregate validation
results may be committed to the repository.

Observed counts are snapshot-specific and may change
during future ingestion runs.
