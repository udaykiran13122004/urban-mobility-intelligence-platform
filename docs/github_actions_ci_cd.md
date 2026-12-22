# GitHub Actions CI/CD

## Objective

Automate reproducible regression testing, database
initialization, Airflow validation and continuous
delivery of validated source packages.

## Workflow Architecture

The workflow contains four jobs:

| Job | Responsibility |
|---|---|
| Core regression | Python, Spark, PostgreSQL and quality testing |
| Airflow regression | Independent DAG structure validation |
| CI validation | Require both regression jobs to succeed |
| Validated delivery | Package source after successful validation |

The workflow runs on pushes to main and CI branches,
pull requests targeting main and manual execution.

Delivery runs only after successful CI validation and
is excluded from pull request executions.

## Runtime Isolation

- Ubuntu 24.04 GitHub-hosted runners.
- Python 3.14.4.
- Java 17 using Temurin.
- PostgreSQL 17 temporary service container.
- Independent Airflow virtual environment.
- Temporary mobility data roots.

CI does not require permanent historical publications,
live Kafka checkpoints or local database credentials.

PostgreSQL credentials are generated specifically for
the temporary service. Credential creation refuses
to overwrite existing files.

Airflow dependency installation uses a constraints
file verified against a SHA-256 fingerprint.

## Security Controls

- GitHub Actions references pinned to full commit SHAs.
- Workflow token permissions limited to contents read.
- Checkout credential persistence disabled.
- Disposable PostgreSQL service credentials.
- Generated credential files restricted to mode 600.
- Permanent local credential files excluded from Git.
- Delivery source checked for forbidden data paths.
- No permanent datasets uploaded.

The test result validator rejects failed, skipped
or incomplete regression suites.

## Continuous Delivery

Source packages are generated from the exact validated
Git commit using git archive.

Each delivery contains:

- Versioned source archive.
- Archive file inventory.
- JSON provenance manifest.
- SHA-256 checksum inventory.

The provenance manifest identifies the commit,
workflow run and execution attempt.

Test logs and delivery artifacts have a seven-day
retention period.

## Controlled Failure Testing

A separate disposable branch introduced one intentional
regression failure.

The core regression and aggregate CI jobs failed,
while the independent Airflow job passed.

The delivery job was skipped and no delivery artifact
was generated.

The failing test is excluded from the implementation
branch.

## Validated Results

| Metric | Result |
|---|---:|
| Workflow jobs | 4 |
| Project regression tests passed | 180 |
| Airflow structural tests passed | 8 |
| Combined automated tests passed | 188 |
| Unexpected test failures | 0 |
| Successful CI test artifacts | 2 |
| Delivery checksum validation | Passed |
| Commit provenance validation | Passed |
| Controlled failure propagation | Passed |
| Failed-run delivery artifacts | 0 |

## GitHub Actions Evidence

- Successful initial CI run: 51126330696.
- Successful continuous delivery run: 51127426535.
- Controlled failure run: 51128575351.

The controlled failure run is intentionally unsuccessful.
It demonstrates that failed tests block delivery.

## Operational Limitations

- Continuous delivery packages source code; it does not
  deploy to a production environment.
- CI uses synthetic fixtures and temporary infrastructure.
- Full-scale historical and live streaming integration
  remains validated separately in the local environment.
- Direct project dependencies are pinned; the project
  does not yet have a complete transitive dependency lock.
- Hosted runner images and Java patch versions may change.
- Workflow artifacts are subject to configured retention.

Production deployment and additional operational
hardening remain future work.

## Protected Main Branch Integration

A repository ruleset was activated with the following controls:

- Required pull requests for changes to main.
- Required successful CI validation from GitHub Actions.
- Up-to-date branch requirement.
- Force push prevention.
- Main branch deletion prevention.
- No bypass actors.

Mandatory reviewer approvals are set to zero for independent
development.

The implementation was merged through pull request #1
without bypassing the configured protection rules.

Evidence:

- Ruleset ID: 30244263.
- Main merge commit: 0d5ade62df284dd7023a0529d2ef90513ddfeaec.
- Main branch workflow run: 51131949619.
- Combined regression tests: 188 passed.
- Final delivery checksum and provenance verification: Passed.
