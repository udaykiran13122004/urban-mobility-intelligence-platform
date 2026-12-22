import argparse
import os
import secrets
import tomllib

from pathlib import Path


def prepare_credentials(root):

    root = Path(root).resolve()

    with (root / "config/sources.toml").open("rb") as file:

        config = tomllib.load(file)["postgres"]

    if config["host"] not in {"localhost", "127.0.0.1"}:

        raise ValueError("CI database must be local")

    if config["database"] != "urban_mobility":

        raise ValueError("Unexpected CI database")

    roles = config["roles"]

    if set(roles) != {"admin", "loader", "reader"}:

        raise ValueError("Unexpected database roles")

    admin_password = os.environ["CI_POSTGRES_PASSWORD"]

    if not admin_password.strip():

        raise ValueError("Empty CI database password")

    directory = root / "infra/postgres/.secrets"

    if directory.resolve() != directory:

        raise ValueError("Unexpected credential directory")

    paths = {}

    for role, details in roles.items():

        path = root / details["password_file"]

        if path.resolve().parent != directory:

            raise ValueError("Unexpected credential path")

        paths[role] = path

    if len(set(paths.values())) != len(roles):

        raise ValueError("Duplicate credential paths")

    for path in paths.values():

        if path.exists() or path.is_symlink():

            raise FileExistsError(
                f"Refusing to overwrite: {path}"
            )

    directory.mkdir(
        parents=True,
        exist_ok=True,
        mode=0o700
    )

    for role, path in paths.items():

        password = (
            admin_password if role == "admin"
            else secrets.token_hex(32)
        )

        descriptor = os.open(
            path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            0o600
        )

        with os.fdopen(descriptor, "w") as file:

            file.write(password + "\n")

        print("CI credential prepared:", role)

    print("ISOLATED CI CREDENTIAL PREPARATION: PASSED")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--root", required=True, type=Path
    )

    args = parser.parse_args()

    prepare_credentials(args.root)


if __name__ == "__main__":
    main()
