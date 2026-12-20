# Azure Blob Storage Integration

## Overview

The platform implements Azure Blob Storage integration
using Microsoft's Azurite storage emulator.

Local development was selected because an active Azure
cloud subscription was unavailable.

Actual Azure cloud deployment and ADLS Gen2 hierarchical
namespace integration remain future work.

## Validated Environment

- Ubuntu on WSL 2
- Python 3.14.4
- Docker Desktop
- Azurite 3.37.0
- Azure Storage Blob SDK 12.30.3
- Azure Storage API version 2024-11-04

## Storage Infrastructure

| Container | Responsibility |
|---|---|
| raw | Original source archives |
| bronze | Validated source-level records |
| silver | Cleansed datasets (planned) |
| gold | Analytical datasets (planned) |
| audit | Operational artifacts and storage test evidence |

All five containers were created with private access.

## Implemented Modules

| Module | Responsibility |
|---|---|
| src/storage/client.py | Configuration and authenticated connectivity |
| src/storage/initialize.py | Idempotent container initialization |
| src/storage/blob_store.py | Upload and checksum verification |
| src/storage/upload_month.py | Monthly historical file transfer |
| src/storage/reconcile.py | Independent storage reconciliation |
| tests/test_blob_storage.py | Automated storage tests |

## Local Infrastructure Setup

Start Docker Desktop.

Create a persistent data directory on an available
Windows drive. The validated environment uses:

    D:\urban-mobility-data\azurite

Pull the pinned Azurite image:

    docker pull mcr.microsoft.com/azure-storage/azurite:3.37.0

For first-time container creation, execute in PowerShell:

    docker run -d --name mobility-azurite --memory 512m --cpus 1 -p 127.0.0.1:10000:10000 --mount "type=bind,source=D:\urban-mobility-data\azurite,target=/data" mcr.microsoft.com/azure-storage/azurite:3.37.0 azurite-blob --blobHost 0.0.0.0 --location /data

For subsequent sessions:

    docker start mobility-azurite

Create and activate a Python virtual environment:

    python3 -m venv .venv
    source .venv/bin/activate
    python -m pip install -r requirements.txt

Configure the local data root and the Azurite Blob Storage
connection string through environment variables.

    export MOBILITY_DATA_ROOT="/path/to/local/data"
    export AZURE_STORAGE_CONNECTION_STRING="<Azurite connection string>"

Official emulator connection instructions:

https://learn.microsoft.com/en-us/azure/storage/common/storage-connect-azurite

## Execution Commands

Initialize storage containers:

    python -m src.storage.initialize

Transfer historical datasets:

    python -m src.storage.upload_month --month 202610
    python -m src.storage.upload_month --month 202611

Independently reconcile stored CSV datasets:

    python -m src.storage.reconcile

Run automated tests:

    python -m unittest discover -s tests -v

## Validated Results

| Metric | Result |
|---|---:|
| Raw ZIP archives | 2 |
| Bronze CSV files | 8 |
| Bronze manifests | 2 |
| Total historical files | 12 |
| October records | 5,088,365 |
| November records | 3,729,718 |
| Total reconciled records | 8,818,083 |
| Record count discrepancies | 0 |
| Validated storage bytes | 2,292,418,709 |
| Successful historical transfers and replays | 4 |
| Storage unit tests passed | 16 |
| Total project tests passed | 26 |

## Reliability Features

- Configuration-driven storage integration.
- Local endpoint restriction.
- Idempotent infrastructure initialization.
- Memory-conscious file transfers.
- SHA-256 source and stored content validation.
- Overwrite protection.
- Monthly partition inventory reconciliation.
- Independent CSV schema and record count validation.
- Controlled failure handling.
- Transfer and reconciliation audit records.

## Implementation Boundaries

Azurite provides local Blob Storage emulation. It is not
an actual Azure Data Lake Storage Gen2 deployment.

Azure cloud authentication, hierarchical namespaces,
direct ADLS connectivity and cloud access control have
not been implemented or validated.

Transfer and reconciliation audits are currently
persisted in the local filesystem.

The current upload implementation assumes sequential
execution and immutable source files.

Silver and Gold containers are initialized, but their
analytical transformations remain future work.

The automated storage tests use mocks and temporary
fixtures. Separate real-data integration runs were
performed successfully against Azurite.

Raw datasets, virtual environments, generated storage
files and execution artifacts are excluded from Git.
