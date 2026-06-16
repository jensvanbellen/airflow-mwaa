from __future__ import annotations

from typing import Any

import pendulum
from airflow.exceptions import AirflowException
from airflow.sdk.definitions.context import Context
from fivetran_provider_async.hooks import FivetranHook
from fivetran_provider_async.operators import FivetranOperator


class FivetranOperatorWithFallback(FivetranOperator):
    """FivetranOperator that verifies sync success via API on empty-message trigger errors.

    Transient Fivetran API errors during trigger polling cause the trigger to fire
    status=error with an empty message, even when the underlying sync completed. This
    subclass detects that pattern and calls the Fivetran API directly to confirm the
    actual sync outcome before raising.
    """

    def execute_complete(self, context: Context, event: dict[str, Any] | None = None) -> Any:
        """Handle trigger completion, falling back to API verification on empty-message errors.

        Args:
            context: The Airflow task context.
            event: The trigger event dict, expected to contain 'status' and 'message' keys.

        Returns:
            The result from the parent execute_complete when the event is not an empty error.

        Raises:
            AirflowException: If the Fivetran connector genuinely failed or if the API
                confirms failure after an empty-message trigger error.
        """
        if not (event and event.get("status") == "error" and not event.get("message", "").strip()):
            return super().execute_complete(context, event)

        # Empty error: transient API failure during polling. Verify via Fivetran API directly.
        hook = FivetranHook(fivetran_conn_id=self.fivetran_conn_id)
        connector = hook.get_connector(self.connector_id)
        succeeded_at_str = connector.get("succeeded_at")
        failed_at_str = connector.get("failed_at")

        if succeeded_at_str:
            succeeded_at = pendulum.parse(succeeded_at_str)
            failed_at = pendulum.parse(failed_at_str) if failed_at_str else None
            run_start = context["dag_run"].start_date

            sync_succeeded = failed_at is None or succeeded_at > failed_at
            completed_after_run = run_start is None or succeeded_at > run_start

            if sync_succeeded and completed_after_run:
                self.log.warning(
                    "Fivetran trigger reported empty error for connector %s but connector "
                    "succeeded at %s — treating as success (likely transient API poll error).",
                    self.connector_id,
                    succeeded_at,
                )
                return

        raise AirflowException(
            f"Fivetran connector {self.connector_id} failed. "
            f"Trigger reported status=error with empty message and Fivetran API confirms failure. "
            f"succeeded_at={succeeded_at_str!r}, failed_at={failed_at_str!r}."
        )
