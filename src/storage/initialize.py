import logging

from azure.core.exceptions import ResourceExistsError

from src.settings import load_config
from src.storage.client import get_blob_service_client


logger = logging.getLogger(__name__)


def initialize_storage():
    """Create and validate required storage containers."""

    config = load_config()["blob_storage"]
    required = config["containers"]

    created = 0
    existing = 0

    with get_blob_service_client() as client:

        for name in required:
            try:
                client.create_container(
                    name=name,
                    public_access=None
                )

                created += 1
                logger.info("Created container: %s", name)

            except ResourceExistsError:
                existing += 1
                logger.info("Container already exists: %s", name)

            properties = (
                client.get_container_client(name)
                .get_container_properties()
            )

            if properties.get("public_access"):
                raise RuntimeError(
                    f"Unexpected public access: {name}"
                )

        available = {
            container["name"]
            for container in client.list_containers()
        }

        missing = set(required) - available

        if missing:
            raise RuntimeError(
                f"Required containers missing: {missing}"
            )

    print("=" * 60)
    print("STORAGE INITIALIZATION SUMMARY")
    print("=" * 60)
    print("Storage mode:", config["mode"])
    print("Required containers:", len(required))
    print("Created containers:", created)
    print("Existing containers:", existing)
    print("Validated containers:", sorted(required))
    print("STORAGE INITIALIZATION: PASSED")

    return {
        "created": created,
        "existing": existing,
        "total_required": len(required)
    }


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    initialize_storage()


if __name__ == "__main__":
    main()
