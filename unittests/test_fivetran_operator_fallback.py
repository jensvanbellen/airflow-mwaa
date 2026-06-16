import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock
from unittest.mock import patch

import pendulum
from airflow.exceptions import AirflowException


# Ensure the plugins directory is on sys.path so `operators.fivetran` resolves.
_plugins_dir = str(Path(__file__).parent.parent / "plugins")
if _plugins_dir not in sys.path:
    sys.path.insert(0, _plugins_dir)

from operators.fivetran import FivetranOperatorWithFallback  # noqa: E402


class TestFivetranOperatorWithFallback(unittest.TestCase):
    """Tests for FivetranOperatorWithFallback.execute_complete fallback logic."""

    def _make_operator(self) -> FivetranOperatorWithFallback:
        """Return a minimal operator instance for testing."""
        return FivetranOperatorWithFallback(
            task_id="test_fivetran",
            connector_id="test_connector_abc",
            fivetran_conn_id="fivetran_default",
        )

    def _make_context(self, run_start: pendulum.DateTime) -> dict:
        """Build a minimal Airflow context dict with a dag_run stub."""
        dag_run = MagicMock()
        dag_run.start_date = run_start
        return {"dag_run": dag_run}

    # ------------------------------------------------------------------
    # Case 1: empty error + Fivetran API confirms success
    # ------------------------------------------------------------------
    @patch("operators.fivetran.FivetranHook")
    def test_empty_error_api_confirms_success_no_exception(self, mock_hook_cls):
        """Empty-message trigger error + sync succeeded after run start → no exception raised."""
        run_start = pendulum.datetime(2024, 5, 1, 6, 0, 0, tz="UTC")
        succeeded_at = pendulum.datetime(2024, 5, 1, 7, 0, 0, tz="UTC")
        failed_at = pendulum.datetime(2024, 5, 1, 5, 0, 0, tz="UTC")  # older than succeeded_at

        mock_hook_cls.return_value.get_connector.return_value = {
            "succeeded_at": succeeded_at.isoformat(),
            "failed_at": failed_at.isoformat(),
        }

        op = self._make_operator()
        context = self._make_context(run_start)
        event = {"status": "error", "message": ""}

        # Should NOT raise
        result = op.execute_complete(context, event)
        self.assertIsNone(result)
        mock_hook_cls.return_value.get_connector.assert_called_once_with("test_connector_abc")

    # ------------------------------------------------------------------
    # Case 2: empty error + Fivetran API confirms failure (failed_at > succeeded_at)
    # ------------------------------------------------------------------
    @patch("operators.fivetran.FivetranHook")
    def test_empty_error_api_confirms_failure_raises(self, mock_hook_cls):
        """Empty-message trigger error + failed_at > succeeded_at → AirflowException raised."""
        run_start = pendulum.datetime(2024, 5, 1, 6, 0, 0, tz="UTC")
        succeeded_at = pendulum.datetime(2024, 5, 1, 5, 0, 0, tz="UTC")
        failed_at = pendulum.datetime(2024, 5, 1, 7, 30, 0, tz="UTC")  # more recent than succeeded_at

        mock_hook_cls.return_value.get_connector.return_value = {
            "succeeded_at": succeeded_at.isoformat(),
            "failed_at": failed_at.isoformat(),
        }

        op = self._make_operator()
        context = self._make_context(run_start)
        event = {"status": "error", "message": "   "}  # whitespace-only also treated as empty

        with self.assertRaises(AirflowException) as cm:
            op.execute_complete(context, event)

        self.assertIn("test_connector_abc", str(cm.exception))
        self.assertIn("failed_at", str(cm.exception))

    # ------------------------------------------------------------------
    # Case 3: empty error + succeeded_at predates run start (stale success)
    # ------------------------------------------------------------------
    @patch("operators.fivetran.FivetranHook")
    def test_empty_error_stale_success_raises(self, mock_hook_cls):
        """Empty-message trigger error + succeeded_at before run start → AirflowException raised."""
        run_start = pendulum.datetime(2024, 5, 1, 8, 0, 0, tz="UTC")
        # succeeded_at is before the current DAG run started — this is a stale previous success
        succeeded_at = pendulum.datetime(2024, 5, 1, 3, 0, 0, tz="UTC")

        mock_hook_cls.return_value.get_connector.return_value = {
            "succeeded_at": succeeded_at.isoformat(),
            "failed_at": None,
        }

        op = self._make_operator()
        context = self._make_context(run_start)
        event = {"status": "error", "message": ""}

        with self.assertRaises(AirflowException) as cm:
            op.execute_complete(context, event)

        self.assertIn("test_connector_abc", str(cm.exception))

    # ------------------------------------------------------------------
    # Case 4: non-empty error message → delegates to super (raises AirflowException)
    # ------------------------------------------------------------------
    def test_non_empty_error_delegates_to_super(self):
        """Non-empty error message → parent execute_complete is called, which raises AirflowException."""
        op = self._make_operator()
        context = self._make_context(pendulum.now("UTC"))
        event = {"status": "error", "message": "Fivetran API rate limit exceeded"}

        # The parent FivetranOperator.execute_complete raises AirflowException for error events.
        with self.assertRaises(AirflowException) as cm:
            op.execute_complete(context, event)

        # Confirm the original message is surfaced
        self.assertIn("Fivetran API rate limit exceeded", str(cm.exception))

    # ------------------------------------------------------------------
    # Extra: non-error status passes through to super normally
    # ------------------------------------------------------------------
    def test_success_event_delegates_to_super(self):
        """A success event (status != 'error') passes through to the parent without API call."""
        op = self._make_operator()
        context = self._make_context(pendulum.now("UTC"))
        event = {"status": "success", "message": ""}

        # Parent's execute_complete for a success event should not raise.
        # We patch the parent to avoid actual Fivetran API calls.
        with patch.object(FivetranOperatorWithFallback.__bases__[0], "execute_complete", return_value="ok") as mock_parent:
            result = op.execute_complete(context, event)
            mock_parent.assert_called_once_with(context, event)
            self.assertEqual(result, "ok")


if __name__ == "__main__":
    unittest.main()
