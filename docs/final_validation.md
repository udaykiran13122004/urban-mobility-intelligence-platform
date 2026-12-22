# Final Integration and Validation Report

## Validation Scope

The platform was validated using actual historical Citi Bike
datasets and previously collected live GBFS events.

Final integration validation independently reconciled existing
publications and analytical serving records without rebuilding
the permanent datasets or fetching additional live events.

## Historical Validation

| Metric | Validated result |
|---|---:|
| Historical source months | 2 |
| Source ZIP archives validated | 2 |
| Bronze CSV files present | 8 |
| October 2026 accepted trips | 5,088,365 |
| November 2026 accepted trips | 3,729,718 |
| Total accepted historical trips | 8,818,083 |
| Historical quality checks passed | 22 |
| PostgreSQL historical quality checks passed | 10 |
| Analytical mart reconciliations | 12 |
| Historical baseline files preserved | 6 |

## Streaming Validation

| Metric | Validated result |
|---|---:|
| Unique streaming events | 32,773 |
| Station-window records | 15,126 |
| Status observations | 20,168 |
| Fresh observations | 19,564 |
| Bike shortage observations | 1,396 |
| Dock shortage observations | 1,001 |
| Validated Kafka topics | 4 |
| Validated Kafka partitions | 6 |
| Latest committed Bronze batch | 9 |
| Kafka offset lag | 0 |
| Streaming quality checks passed | 9 |
| PostgreSQL streaming quality checks passed | 6 |
| Streaming Gold and checkpoint files preserved | 3,053 |

The stored streaming dataset represents the validated observation
snapshot, not a continuously refreshed live production service.

## Data Integrity

All 47 historical and streaming reconciliation checks passed.

The six historical baseline files and 3,053 streaming Gold
and checkpoint files retained their original checksums.

The streaming file inventory was also verified to be unchanged.

Raw ZIP archive integrity was verified. Bronze file presence
was confirmed, but the final validation did not repeat a
byte-for-byte comparison of every extracted CSV against its
archive entry.

## Operational Monitoring

| Metric | Validated result |
|---|---:|
| Configured quality scopes | 6 |
| Configured quality rules | 38 |
| Unresolved pipeline failures | 0 |
| Stale pipeline executions | 0 |
| Missing pipeline audit scopes | 0 |
| Critical monitoring failures | 0 |
| Fresh observation ratio | 97.01% |
| Freshness warning generated | Yes |
| Persistent warning alert verified | Yes |

The latest stored streaming observation exceeded the configured
freshness threshold because live ingestion was intentionally
not refreshed during final validation.

This expected warning demonstrated that the monitoring and
alerting framework was operational.

Across reconciliation and monitoring, 54 rule evaluations
were performed: 53 passed and one violated a warning threshold.
There were no critical failures or evaluation errors.

## Orchestration Validation

| Metric | Validated result |
|---|---:|
| Airflow DAGs | 6 |
| Defined tasks | 26 |
| Latest historical DAG successful tasks | 8 |
| Latest streaming DAG successful tasks | 10 |
| DAG import errors | 0 |
| Metadata database integrity | Passed |
| Retry handling validation | Passed |
| Critical quality failure propagation | Passed |
| Warning-only downstream execution | Passed |

## PostgreSQL Performance

The measured database size was 768 MB, including
the 749 MB route performance mart and its indexes.

### Final Query Benchmarks

| Query | Median client latency | Database execution |
|---|---:|---:|
| Historical monthly publications | 1.138 ms | 0.054 ms |
| Historical daily mart count | 1.262 ms | 0.040 ms |
| Historical route mart count | 106.604 ms | 236.836 ms |
| Streaming availability summary | 4.895 ms | 5.065 ms |

Each query used one warm-up execution and five measured
client executions. Database execution time was collected
from a separate EXPLAIN ANALYZE execution.

### Previous Index Optimization Benchmarks

| Query | Before | After | Latency reduction | Speedup |
|---|---:|---:|---:|---:|
| Top Routes | 551.233 ms | 0.378 ms | 99.93% | 1458.29x |
| Inbound Routes | 17.838 ms | 0.220 ms | 98.77% | 81.08x |

Before-and-after query result checksums were identical.
The recorded execution plans confirmed index usage.

These are local measurements for specific queries.
They do not establish production concurrency, throughput
or platform-wide performance guarantees.

## Continuous Integration and Delivery

| Metric | Validated result |
|---|---:|
| Core regression tests | 180 |
| Airflow structural tests | 8 |
| Combined automated tests | 188 |
| Successful main workflow jobs | 4 |
| Main branch protection | Active |
| Controlled CI failure propagation | Passed |
| Delivery blocking on failed tests | Passed |
| Delivery SHA-256 integrity | Passed |
| Delivery commit provenance | Passed |

The Milestone 13 integration was merged through pull request #1,
with validated main commit 0d5ade62df284dd7023a0529d2ef90513ddfeaec.

GitHub Actions evidence:

- Initial CI validation: 51126330696.
- Validated delivery: 51127426535.
- Controlled failure experiment: 51128575351.
- Protected main branch execution: 51131949619.

The final release candidate will undergo another regression
and CI/CD validation before version 1.0.0 is published.

## Environment and Limitations

Validation was performed using a local WSL2 environment
with approximately 3.7 GiB of memory available to the system.

The platform uses local Spark execution, Docker-hosted
infrastructure, an Azurite storage emulator, and manually
triggered Airflow workflows.

GitHub-hosted CI/CD independently executes regression tests
and generates verified source delivery artifacts.

Known limitations include:

- No deployed production cloud infrastructure.
- Single-node local Kafka configuration.
- Retention-limited Kafka replay.
- SQLite Airflow metadata storage.
- No demonstrated production-scale concurrent workloads.
- No complete disaster recovery or off-site backup solution.
- No automated external alert delivery.
- Freshness dependent on incremental pipeline execution.

These boundaries distinguish implemented and validated
capabilities from future production enhancements.
