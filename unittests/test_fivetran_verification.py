import unittest
from unittest.mock import MagicMock

from airflow.exceptions import AirflowException


class TestFivetranVerification(unittest.TestCase):
    """Test the verification function that checks Fivetran connector sync status."""

    def setUp(self):
        """Set up the test environment."""
        # Create a mock for the FivetranHook
        self.mock_hook = MagicMock()

        # Define the verification function we're testing
        def verify_fivetran_sync(fivetran_conn_id, connector_id):
            """
            Verify that a Fivetran connector sync completed successfully.
            Raises an AirflowException if the sync did not succeed.
            """
            # In a real scenario, this would create a FivetranHook
            # Here we just use our mock directly
            hook = self.mock_hook
            connector_details = hook.get_connector(connector_id)
            status = connector_details["data"]["status"]

            if status["sync_state"] != "succeeded":
                raise AirflowException(f"Fivetran sync failed for connector {connector_id} — status: {status}")

        self.verify_fivetran_sync = verify_fivetran_sync

    def test_successful_sync_verification(self):
        """Test that verification passes when sync is successful."""
        # Set up the mock to return a successful sync state
        self.mock_hook.get_connector.return_value = {"data": {"status": {"sync_state": "succeeded"}}}

        # This should not raise an exception
        self.verify_fivetran_sync("fivetran_default", "test_connector_id")

        # Verify the hook was called correctly
        self.mock_hook.get_connector.assert_called_once_with("test_connector_id")

    def test_failed_sync_verification(self):
        """Test that verification raises exception when sync failed."""
        # Set up the mock to return a failed sync state
        failed_status = {
            "sync_state": "failed",
            "error_message": "API authentication failed",
        }

        self.mock_hook.get_connector.return_value = {"data": {"status": failed_status}}

        # This should raise an AirflowException
        with self.assertRaises(AirflowException) as context:
            self.verify_fivetran_sync("fivetran_default", "test_connector_id")

        # Check the exception message contains the status information
        self.assertIn("failed", str(context.exception))
        self.assertIn(str(failed_status), str(context.exception))

    def test_incomplete_sync_verification(self):
        """Test that verification raises exception when sync is incomplete."""
        # Set up the mock to return an incomplete sync state
        incomplete_status = {"sync_state": "syncing", "is_syncing": True}

        self.mock_hook.get_connector.return_value = {"data": {"status": incomplete_status}}

        # This should raise an AirflowException
        with self.assertRaises(AirflowException) as context:
            self.verify_fivetran_sync("fivetran_default", "test_connector_id")

        # Check the exception message contains the status information
        self.assertIn("syncing", str(context.exception))
        self.assertIn(str(incomplete_status), str(context.exception))


if __name__ == "__main__":
    unittest.main()
