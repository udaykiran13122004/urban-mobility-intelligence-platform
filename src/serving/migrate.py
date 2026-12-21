import hashlib

from src.serving.postgres_client import (
    PROJECT_ROOT,
    get_connection
)


def migrate():

    directory = PROJECT_ROOT / "infra/postgres/migrations"

    with get_connection("admin") as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                "SELECT pg_advisory_xact_lock(710042::bigint)"
            )

            cursor.execute("""
                CREATE SCHEMA IF NOT EXISTS control
                    AUTHORIZATION mobility_admin;

                REVOKE ALL ON SCHEMA control
                    FROM PUBLIC, mobility_loader, mobility_reader;

                CREATE TABLE IF NOT EXISTS control.schema_migrations (
                    migration_name TEXT PRIMARY KEY,
                    sha256 TEXT NOT NULL,
                    applied_at_utc TIMESTAMPTZ NOT NULL DEFAULT now()
                );
            """)

            for path in sorted(directory.glob("*.sql")):

                payload = path.read_bytes()

                checksum = hashlib.sha256(payload).hexdigest()

                cursor.execute("""
                    SELECT sha256
                    FROM control.schema_migrations
                    WHERE migration_name = %s
                """, (path.name,))

                existing = cursor.fetchone()

                if existing is not None:

                    if existing[0] != checksum:
                        raise RuntimeError(
                            f"Applied migration modified: {path.name}"
                        )

                    print("SKIPPED:", path.name)
                    continue

                cursor.execute(payload.decode("utf-8"))

                cursor.execute("""
                    INSERT INTO control.schema_migrations
                    (migration_name, sha256)
                    VALUES (%s, %s)
                """, (path.name, checksum))

                print("APPLIED:", path.name)

    print("DATABASE MIGRATIONS: PASSED")


if __name__ == "__main__":
    migrate()
