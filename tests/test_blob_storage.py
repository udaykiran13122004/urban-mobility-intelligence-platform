import csv
import hashlib
import json
import os
import tempfile
import unittest

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from azure.core.exceptions import ResourceNotFoundError

from src.ingestion.extract_trips import EXPECTED_COLUMNS
from src.storage.client import get_blob_service_client
from src.storage.blob_store import (
    BlobIntegrityError,
    get_blob,
    sha256_file,
    verify_blob,
    upload_file
)
from src.storage.reconcile import count_csv_rows
from src.storage.upload_month import upload_month


class BlobStorageTests(unittest.TestCase):

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

        self.root = Path(self.temp.name)
        self.path = self.root / "sample.txt"

        self.content = b"Urban Mobility Storage Test"
        self.path.write_bytes(self.content)

        self.checksum = hashlib.sha256(
            self.content
        ).hexdigest()

        self.service = Mock()
        self.blob = self.service.get_blob_client.return_value

        self.properties = SimpleNamespace(
            size=len(self.content),
            metadata={"sha256": self.checksum}
        )

        self.blob.get_blob_properties.return_value = (
            self.properties
        )

        self.blob.download_blob.return_value.chunks.return_value = [
            self.content
        ]

    def test_file_checksum(self):
        self.assertEqual(
            sha256_file(self.path),
            self.checksum
        )

    def test_unknown_container(self):
        with self.assertRaises(ValueError):
            get_blob(
                self.service,
                "unknown-container",
                "sample.txt"
            )

        self.service.get_blob_client.assert_not_called()

    def test_invalid_blob_name(self):
        for name in ["", "../sample.txt", "/sample.txt"]:
            with self.subTest(name=name):
                with self.assertRaises(ValueError):
                    get_blob(self.service, "audit", name)

    def test_missing_local_file(self):
        with self.assertRaises(FileNotFoundError):
            upload_file(
                self.service,
                "audit",
                "missing.txt",
                self.root / "missing.txt"
            )

        self.service.get_blob_client.assert_not_called()

    def test_new_blob_upload(self):
        self.blob.get_blob_properties.side_effect = [
            ResourceNotFoundError("Blob not found"),
            self.properties
        ]

        result = upload_file(
            self.service,
            "audit",
            "sample.txt",
            self.path
        )

        self.assertEqual(result["status"], "UPLOADED")
        self.assertEqual(result["sha256"], self.checksum)

        self.blob.upload_blob.assert_called_once()

        kwargs = self.blob.upload_blob.call_args.kwargs

        self.assertFalse(kwargs["overwrite"])
        self.assertEqual(
            kwargs["metadata"]["sha256"],
            self.checksum
        )

    def test_existing_blob_reused(self):
        result = upload_file(
            self.service,
            "audit",
            "sample.txt",
            self.path
        )

        self.assertEqual(result["status"], "SKIPPED")
        self.blob.upload_blob.assert_not_called()

    def test_blob_size_mismatch(self):
        self.properties.size += 1

        with self.assertRaises(BlobIntegrityError):
            verify_blob(
                self.blob,
                len(self.content),
                self.checksum
            )

    def test_checksum_metadata_mismatch(self):
        self.properties.metadata["sha256"] = "invalid"

        with self.assertRaises(BlobIntegrityError):
            verify_blob(
                self.blob,
                len(self.content),
                self.checksum
            )

    def test_actual_blob_content_mismatch(self):
        self.blob.download_blob.return_value.chunks.return_value = [
            b"x" * len(self.content)
        ]

        with self.assertRaises(BlobIntegrityError):
            verify_blob(
                self.blob,
                len(self.content),
                self.checksum
            )

    def write_csv(self, header, rows):
        path = self.root / "sample.csv"

        with path.open(
            "w",
            encoding="utf-8",
            newline=""
        ) as file:

            writer = csv.writer(file)
            writer.writerow(header)
            writer.writerows(rows)

        return path

    def test_valid_csv_reconciliation(self):
        row = ["test"] * len(EXPECTED_COLUMNS)

        path = self.write_csv(
            EXPECTED_COLUMNS,
            [row, row, []]
        )

        self.assertEqual(count_csv_rows(path), 2)

    def test_invalid_csv_header(self):
        path = self.write_csv(
            ["invalid_column"],
            [["value"]]
        )

        with self.assertRaises(ValueError):
            count_csv_rows(path)

    def test_invalid_csv_row_width(self):
        path = self.write_csv(
            EXPECTED_COLUMNS,
            [["value"]]
        )

        with self.assertRaises(ValueError):
            count_csv_rows(path)

    def check_failure_audit(self, month, error_type):

        with patch.dict(
            os.environ,
            {"MOBILITY_DATA_ROOT": str(self.root)}
        ), patch(
            "src.storage.upload_month.get_blob_service_client"
        ) as factory:

            with self.assertRaises(error_type):
                upload_month(month)

            factory.assert_not_called()

        files = list(
            (self.root / "audit/storage").glob("*.json")
        )

        self.assertEqual(len(files), 1)

        audit = json.loads(files[0].read_text())

        self.assertEqual(audit["status"], "FAILED")
        self.assertEqual(
            audit["error_type"],
            error_type.__name__
        )
        self.assertEqual(audit["files"], [])

    def test_invalid_month_failure_audit(self):
        self.check_failure_audit(
            "202613", ValueError
        )

    def test_missing_source_failure_audit(self):
        self.check_failure_audit(
            "202610", FileNotFoundError
        )

    def test_missing_connection_string(self):
        with patch.dict(
            os.environ,
            {"AZURE_STORAGE_CONNECTION_STRING": ""}
        ):
            with self.assertRaises(RuntimeError):
                get_blob_service_client()

    def test_storage_endpoint_restriction(self):
        with patch.dict(
            os.environ,
            {"AZURE_STORAGE_CONNECTION_STRING": "test"}
        ), patch(
            "src.storage.client.BlobServiceClient.from_connection_string"
        ) as factory:

            factory.return_value.url = (
                "https://example.invalid"
            )

            with self.assertRaisesRegex(
                RuntimeError,
                "Storage endpoint mismatch"
            ):
                get_blob_service_client()

            factory.return_value.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
