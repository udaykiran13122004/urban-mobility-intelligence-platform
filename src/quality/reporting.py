import json
import math
import os
import re
import tempfile
import uuid

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from time import perf_counter

from src.settings import load_config, get_data_root
from src.quality.engine import evaluate_quality


def utc_now():

    return datetime.now(timezone.utc).isoformat()


def normalize_evidence(value):

    if value is None or type(value) in (str, int, bool):
        return value

    if type(value) is float:
        return value if math.isfinite(value) else None

    if isinstance(value, Decimal):
        return str(value) if value.is_finite() else None

    if isinstance(value, dict):
        return {
            key: normalize_evidence(item)
            for key, item in value.items()
        }

    if isinstance(value, (list, tuple)):
        return [
            normalize_evidence(item)
            for item in value
        ]

    raise TypeError("Unsupported quality evidence type")


def create_report(scope, collector, source_month=None):

    run_id = str(uuid.uuid4())

    started = utc_now()
    timer = perf_counter()

    evidence = None
    assessment = None
    execution_error = None

    stage = "collection"

    try:

        collected = collector()

        stage = "evaluation"

        assessment = evaluate_quality(
            scope, collected["metrics"]
        )

        stage = "evidence_serialization"

        evidence = normalize_evidence(collected)

    except Exception as error:

        execution_error = {
            "stage": stage,
            "error_type": type(error).__name__
        }

    completed = utc_now()

    status = (
        "FAILED"
        if execution_error is not None
        else assessment["status"]
    )

    return {
        "schema_version": 1,
        "run_id": run_id,
        "scope": scope,
        "source_month": source_month,
        "started_at_utc": started,
        "completed_at_utc": completed,
        "duration_seconds": round(
            perf_counter() - timer, 6
        ),
        "status": status,
        "assessment": assessment,
        "evidence": evidence,
        "execution_error": execution_error
    }


def write_report(report, directory=None):

    if directory is None:

        directory = (
            get_data_root()
            / load_config()["data_quality"]["report_directory"]
        )

    directory = Path(directory)

    directory.mkdir(parents=True, exist_ok=True)

    scope = report["scope"]

    if not re.fullmatch(r"[a-z][a-z0-9_]*", scope):
        raise ValueError("Invalid report scope")

    run_id = str(uuid.UUID(report["run_id"]))

    destination = directory / f"{scope}-{run_id}.json"

    if destination.exists():
        raise FileExistsError(destination)

    temporary = None

    try:

        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            prefix=".quality-",
            suffix=".tmp",
            dir=directory,
            delete=False
        ) as file:

            temporary = Path(file.name)

            json.dump(
                report, file,
                indent=4,
                sort_keys=True,
                allow_nan=False
            )

            file.write("\n")
            file.flush()

            os.fsync(file.fileno())

        os.replace(temporary, destination)

    finally:

        if temporary is not None:
            temporary.unlink(missing_ok=True)

    return destination
