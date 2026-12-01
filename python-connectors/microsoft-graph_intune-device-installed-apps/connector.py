"""
Intune detected application installations connector for Dataiku DSS.
"""

import logging
from dataiku.connector import Connector
from azure.identity import ClientSecretCredential

from helpers import (
    listIntuneDetectedAppInstallations,
    raise_if_missing_plugin_parameters
)

logger = logging.getLogger(__name__)


class IntuneDeviceInstalledApps(Connector):
    """Retrieve detected Intune applications associated with managed devices."""

    def __init__(self, config, plugin_config):
        Connector.__init__(self, config, plugin_config)
        raise_if_missing_plugin_parameters(self.plugin_config)

        self.credential = ClientSecretCredential(
            self.plugin_config.get("tenant_id"),
            self.plugin_config.get("client_id"),
            self.plugin_config.get("client_secret")
        )
        self._access_token = None

        self.output_format = self.config.get("output_format", "table")
        if self.output_format not in ("table", "json"):
            raise ValueError("output_format must be 'table' or 'json'")

    def _get_access_token(self):
        import time

        try:
            if self._access_token is None or self._access_token.expires_on < time.time():
                self._access_token = self.credential.get_token(
                    "https://graph.microsoft.com/.default"
                )
            return self._access_token.token
        except Exception as e:
            logger.error("Failed to acquire Microsoft Graph access token: %s", e)
            raise RuntimeError("Token acquisition failed") from e

    def get_read_schema(self):
        return None

    def generate_rows(self, dataset_schema=None, dataset_partitioning=None,
                      partition_id=None, records_limit=-1):
        results = listIntuneDetectedAppInstallations(
            access_token=self._get_access_token(),
            output_format=self.output_format,
            records_limit=records_limit
        )
        for record in results:
            yield record

    def get_writer(self, dataset_schema=None, dataset_partitioning=None,
                   partition_id=None, write_mode="OVERWRITE"):
        raise NotImplementedError("This connector is read-only")

    def get_partitioning(self):
        raise NotImplementedError("Partitioning not supported")

    def list_partitions(self, partitioning):
        return []

    def partition_exists(self, partitioning, partition_id):
        raise NotImplementedError("Partitioning not supported")

    def get_records_count(self, partitioning=None, partition_id=None):
        return len(listIntuneDetectedAppInstallations(
            access_token=self._get_access_token(),
            output_format=self.output_format
        ))
