import os

from azure.storage.blob import BlobServiceClient

from src.settings import load_config


def get_blob_service_client():
    """Create a configured local Blob Storage client."""

    config = load_config()["blob_storage"]

    connection_string = os.getenv(
        config["connection_env"]
    )

    if not connection_string:
        raise RuntimeError(
            f"{config['connection_env']} is not set"
        )

    client = BlobServiceClient.from_connection_string(
        connection_string,
        api_version=config["api_version"]
    )

    if config["mode"] == "azurite":
        expected = config["endpoint"].rstrip("/")
        actual = client.url.rstrip("/")

        if actual != expected:
            client.close()
            raise RuntimeError(
                "Storage endpoint mismatch"
            )
    else:
        client.close()
        raise RuntimeError(
            "Cloud storage mode is not implemented"
        )

    return client
