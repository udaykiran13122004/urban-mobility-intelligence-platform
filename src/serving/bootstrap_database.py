from psycopg import sql

from src.settings import load_config
from src.serving.postgres_client import (
    PROJECT_ROOT,
    get_connection,
    get_password
)


def ensure_role(connection, cursor, role):

    name = load_config()["postgres"]["roles"][role]["username"]

    cursor.execute("""
        SELECT rolcanlogin, rolsuper, rolcreatedb,
               rolcreaterole, rolreplication, rolbypassrls
        FROM pg_roles
        WHERE rolname = %s
    """, (name,))

    existing = cursor.fetchone()

    if existing is not None:

        if existing != (True, False, False, False, False, False):
            raise RuntimeError(f"Unexpected privileges: {name}")

        print("Role already exists:", name)
        return

    verifier = connection.pgconn.encrypt_password(
        get_password(role).encode("utf-8"),
        name.encode("utf-8"),
        b"scram-sha-256"
    ).decode("ascii")

    cursor.execute(
        sql.SQL("""
            CREATE ROLE {}
            LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
            NOREPLICATION NOBYPASSRLS
            PASSWORD {}
        """).format(
            sql.Identifier(name),
            sql.Literal(verifier)
        )
    )

    print("Role created:", name)


def main():

    permissions = (
        PROJECT_ROOT
        / "infra/postgres/schema_permissions.sql"
    )

    with get_connection("admin") as connection:

        with connection.cursor() as cursor:

            ensure_role(connection, cursor, "loader")
            ensure_role(connection, cursor, "reader")

            cursor.execute(
                permissions.read_text(encoding="utf-8")
            )

    print("DATABASE BOOTSTRAP: PASSED")


if __name__ == "__main__":
    main()
