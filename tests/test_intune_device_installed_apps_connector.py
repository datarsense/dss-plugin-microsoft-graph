import json
import os
import sys
from unittest.mock import patch

import pytest
from unittest.mock import MagicMock

# Mock Microsoft Graph SDK dependencies imported by helpers.
sys.modules['kiota_authentication_azure'] = MagicMock()
sys.modules['kiota_authentication_azure.azure_identity_authentication_provider'] = MagicMock()
sys.modules['msgraph_beta'] = MagicMock()
sys.modules['msgraph_beta.generated'] = MagicMock()
sys.modules['msgraph_beta.generated.models'] = MagicMock()
sys.modules['msgraph_beta.generated.models.security'] = MagicMock()
sys.modules['msgraph_beta.generated.models.security.audit_log_query'] = MagicMock()
sys.modules['msgraph_beta.generated.models.security.audit_log_query_status'] = MagicMock()
sys.modules['msgraph_beta.graph_request_adapter'] = MagicMock()
sys.modules['msgraph_core'] = MagicMock()

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '../python-lib'))
from helpers import listIntuneDetectedAppInstallations


APP = {
    "id": "app-1",
    "displayName": "Example App",
    "version": "2.0",
    "publisher": "Example Publisher",
    "platform": "Windows",
    "deviceCount": 1
}

DEVICE = {
    "id": "device-1",
    "deviceName": "LAPTOP-1",
    "userId": "user-1",
    "userPrincipalName": "user@example.com",
    "operatingSystem": "Windows",
    "osVersion": "11",
    "lastSyncDateTime": "2026-01-01T00:00:00Z"
}


class TestListIntuneDetectedAppInstallations:
    @patch("helpers.queryGenericGraphAPI")
    def test_returns_normalized_app_device_rows_and_paginates_both_endpoints(self, query):
        query.side_effect = [[APP], [DEVICE]]

        rows = listIntuneDetectedAppInstallations("token")

        assert rows == [{
            "device_id": "device-1",
            "device_name": "LAPTOP-1",
            "user_id": "user-1",
            "user_principal_name": "user@example.com",
            "operating_system": "Windows",
            "os_version": "11",
            "last_sync_datetime": "2026-01-01T00:00:00Z",
            "app_id": "app-1",
            "app_name": "Example App",
            "app_version": "2.0",
            "app_publisher": "Example Publisher",
            "app_platform": "Windows",
            "app_device_count": 1
        }]
        assert query.call_args_list[0].kwargs["pagination_enabled"] is True
        assert query.call_args_list[1].kwargs["pagination_enabled"] is True
        assert query.call_args_list[0].kwargs["query_params"]["$select"] == (
            "id,displayName,version,publisher,sizeInByte,deviceCount,platform"
        )
        assert query.call_args_list[1].kwargs["api_endpoint"] == (
            "/deviceManagement/detectedApps/app-1/managedDevices"
        )

    @patch("helpers.queryGenericGraphAPI")
    def test_returns_source_objects_as_json(self, query):
        query.side_effect = [[APP], [DEVICE]]

        rows = listIntuneDetectedAppInstallations("token", output_format="json")

        assert len(rows) == 1
        assert json.loads(rows[0]["record_json"]) == {"app": APP, "device": DEVICE}
        assert query.call_args_list[0].kwargs["query_params"] is None
        assert query.call_args_list[1].kwargs["query_params"] is None

    @patch("helpers.queryGenericGraphAPI")
    def test_record_limit_applies_to_associations(self, query):
        second_app = dict(APP, id="app-2")
        query.side_effect = [[APP, second_app], [DEVICE, dict(DEVICE, id="device-2")]]

        rows = listIntuneDetectedAppInstallations("token", records_limit=1)

        assert len(rows) == 1
        assert rows[0]["app_id"] == "app-1"
        assert query.call_count == 2
        assert query.call_args_list[1].kwargs["records_limit"] == 1

    @patch("helpers.queryGenericGraphAPI")
    def test_rejects_unknown_output_format(self, query):
        with pytest.raises(ValueError, match="output_format"):
            listIntuneDetectedAppInstallations("token", output_format="xml")
        query.assert_not_called()

    @patch("helpers.queryGenericGraphAPI")
    def test_fails_if_graph_returns_app_without_id(self, query):
        query.return_value = [{"displayName": "Incomplete app"}]

        with pytest.raises(RuntimeError, match="without an id"):
            listIntuneDetectedAppInstallations("token")
