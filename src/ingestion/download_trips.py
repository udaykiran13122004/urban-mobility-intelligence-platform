import argparse
import logging
import re
import shutil
import time
from datetime import datetime
from pathlib import Path
from urllib.request import urlopen
from http.client import HTTPException
from zipfile import ZipFile, BadZipFile

from src.settings import load_config, get_data_root


logger = logging.getLogger(__name__)


def validate_month(month):
    """Validate the YYYYMM ingestion period."""
    if not re.fullmatch(r"[0-9]{6}", month):
        raise ValueError("Month must use YYYYMM format")

    datetime.strptime(month, "%Y%m")


def validate_archive(path):
    """Validate ZIP contents and CRC integrity."""
    with ZipFile(path) as archive:
        csv_files = [
            name for name in archive.namelist()
            if name.lower().endswith(".csv")
        ]

        if not csv_files:
            raise ValueError("Archive contains no CSV files")

        corrupted = archive.testzip()

        if corrupted:
            raise BadZipFile(
                f"Corrupted archive member: {corrupted}"
            )

    return len(csv_files)


def download_archive(month):
    """Download and validate a historical trip archive."""
    validate_month(month)

    config = load_config()
    historical = config["historical"]

    filename = historical["archive_template"].format(
        month=month
    )

    url = f"{historical['base_url'].rstrip('/')}/{filename}"

    target_dir = (
        get_data_root() / config["storage"]["raw_trips"]
    )

    target_dir.mkdir(parents=True, exist_ok=True)

    destination = target_dir / filename
    temporary = target_dir / f"{filename}.part"

    if destination.exists():
        csv_count = validate_archive(destination)

        logger.info("Existing archive is valid")
        logger.info("CSV files: %s", csv_count)
        logger.info("Skipping repeated download: %s", filename)

        return destination

    attempts = historical["max_attempts"]
    timeout = historical["timeout_seconds"]

    for attempt in range(1, attempts + 1):
        try:
            logger.info(
                "Download attempt %s/%s: %s",
                attempt, attempts, url
            )

            with urlopen(url, timeout=timeout) as response:
                with temporary.open("wb") as output:
                    shutil.copyfileobj(
                        response, output, length=1024 * 1024
                    )

                expected = response.headers.get(
                    "Content-Length"
                )

            if expected and temporary.stat().st_size != int(expected):
                raise IOError("Incomplete download detected")

            csv_count = validate_archive(temporary)
            temporary.replace(destination)

            logger.info("Archive validated successfully")
            logger.info("CSV files: %s", csv_count)
            logger.info("Saved: %s", destination)

            return destination

        except (
            OSError,
            ValueError,
            BadZipFile,
            HTTPException,
            RuntimeError
        ) as error:
            temporary.unlink(missing_ok=True)

            logger.warning(
                "Attempt %s failed: %s", attempt, error
            )

            if attempt == attempts:
                raise

            time.sleep(2 ** (attempt - 1))


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    config = load_config()

    parser = argparse.ArgumentParser(
        description="Download Citi Bike historical trip data"
    )

    parser.add_argument(
        "--month",
        default=config["historical"]["baseline_month"],
        help="Ingestion month in YYYYMM format"
    )

    args = parser.parse_args()

    download_archive(args.month)


if __name__ == "__main__":
    main()
