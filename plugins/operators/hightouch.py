# pyright: reportMissingTypeStubs=false

from datetime import timedelta
from typing import Any
from typing import cast

from airflow.exceptions import AirflowException
from airflow.sdk import TaskGroup
from airflow.sdk.definitions.context import Context
from airflow.sensors.base import BaseSensorOperator
from airflow_provider_hightouch.consts import PENDING_STATUSES
from airflow_provider_hightouch.consts import SUCCESS
from airflow_provider_hightouch.consts import TERMINAL_STATUSES
from airflow_provider_hightouch.consts import WARNING
from airflow_provider_hightouch.hooks.hightouch import HightouchHook
from airflow_provider_hightouch.operators.hightouch import HightouchTriggerSyncOperator
from airflow_provider_hightouch.utils import parse_sync_run_details  # pyright: ignore[reportUnknownVariableType]


PENDING_STATUS_VALUES = set(PENDING_STATUSES)
TERMINAL_STATUS_VALUES = set(TERMINAL_STATUSES)
SUCCESS_STATUS = cast(str, SUCCESS)
WARNING_STATUS = cast(str, WARNING)
HIGHTOUCH_SYNC_RUN_ID_XCOM_KEY = "hightouch_sync_run_id"


class HightouchSyncRunSensor(BaseSensorOperator):
    """Poll an existing Hightouch sync request without starting a new sync."""

    template_fields = ("sync_id", "sync_run_id")

    def __init__(
        self,
        *,
        sync_id: str,
        sync_run_id: Any,
        connection_id: str = "hightouch_default",
        api_version: str = "v3",
        error_on_warning: bool = False,
        **kwargs: Any,
    ):
        super().__init__(**kwargs)  # pyright: ignore[reportUnknownMemberType]
        self.sync_id = sync_id
        self.sync_run_id = sync_run_id
        self.hightouch_conn_id = connection_id
        self.api_version = api_version
        self.error_on_warning = error_on_warning

    def _get_hook(self) -> HightouchHook:
        return HightouchHook(
            hightouch_conn_id=self.hightouch_conn_id,
            api_version=self.api_version,
        )

    def _poll_sync_run(self, hook: HightouchHook, sync_run_id: str) -> bool:
        sync_run_details = hook.get_sync_run_details(self.sync_id, sync_run_id)[0]
        run = cast(Any, parse_sync_run_details(sync_run_details))
        status = cast(str | None, run.status)
        completion_ratio = cast(float, run.completion_ratio)
        error = cast(str | None, run.error)

        self.log.info(
            "Polling Hightouch sync %s request %s. Current status: %s. %s%% completed.",
            self.sync_id,
            sync_run_id,
            status,
            100 * completion_ratio,
        )

        if status in TERMINAL_STATUS_VALUES:
            self.log.info("Hightouch sync request status: %s. Polling complete.", status)
            if error:
                self.log.info("Hightouch sync request error: %s", error)

            if status == SUCCESS_STATUS:
                return True
            if status == WARNING_STATUS and not self.error_on_warning:
                return True
            message = f"Sync {self.sync_id} for request {sync_run_id} failed with status {status} and error: {error}"
            raise AirflowException(message)

        if status not in PENDING_STATUS_VALUES:
            self.log.warning(
                "Unexpected status %s returned for Hightouch sync %s request %s. Will poll again.",
                status,
                self.sync_id,
                sync_run_id,
            )

        return False

    def poke(self, context: Context) -> bool:
        return self._poll_sync_run(self._get_hook(), cast(str, self.sync_run_id))


class HightouchTriggerSyncAndPollSensor(HightouchSyncRunSensor):
    """Start a Hightouch sync once, then poll it from the same rescheduling task.

    Not used by build_hightouch_sync_task_group: in Airflow 3 the executor clears all
    XCom entries for the current task before every execution (including reschedule pokes),
    so xcom_pull returns None on every poke and a new sync is started each time.
    Use the split trigger/wait path instead — the wait sensor reads the trigger task's
    XCom, which is never cleared for the wait sensor.
    """

    template_fields = ("sync_id",)

    def __init__(
        self,
        *,
        sync_id: str,
        connection_id: str = "hightouch_default",
        api_version: str = "v3",
        error_on_warning: bool = False,
        **kwargs: Any,
    ):
        super().__init__(
            sync_id=sync_id,
            sync_run_id="",
            connection_id=connection_id,
            api_version=api_version,
            error_on_warning=error_on_warning,
            **kwargs,
        )

    def poke(self, context: Context) -> bool:
        hook = self._get_hook()
        task_instance = cast(Any, context["ti"])  # pyright: ignore[reportTypedDictNotRequiredAccess]
        xcom_task_id = cast(str, task_instance.task_id)
        sync_run_id = cast(
            str | None,
            task_instance.xcom_pull(task_ids=xcom_task_id, key=HIGHTOUCH_SYNC_RUN_ID_XCOM_KEY),
        )

        if not sync_run_id:
            self.log.info("Starting Hightouch sync %s.", self.sync_id)
            sync_run_id = hook.start_sync(sync_id=self.sync_id)
            task_instance.xcom_push(key=HIGHTOUCH_SYNC_RUN_ID_XCOM_KEY, value=sync_run_id)
            self.log.info("Started Hightouch sync %s request %s.", self.sync_id, sync_run_id)

        return self._poll_sync_run(hook, sync_run_id)


def build_hightouch_sync_task_group(
    *,
    task_id: str,
    sync_id: str,
    timeout: int,
    connection_id: str = "hightouch_default",
    api_version: str = "v3",
    error_on_warning: bool = False,
    poke_interval: int = 60,
    sensor_retries: int = 2,
    sensor_retry_delay: timedelta = timedelta(minutes=1),
    max_active_tis_per_dag: int | None = None,
    **task_kwargs: Any,
) -> TaskGroup:
    """
    Trigger a Hightouch sync once, then poll the returned request id in reschedule mode.

    Uses a split trigger/wait design: the trigger task writes the sync_run_id to XCom and
    completes (retries=0, so its XCom is never cleared). The wait sensor reads the trigger's
    XCom on each poke. This is safe in Airflow 3 because the executor clears only the
    current task's own XCom before each execution (including reschedule pokes) — the trigger
    task's XCom is untouched by the wait sensor's clearing cycle.
    """
    # Match the dbt TaskGroup convention used elsewhere in this repo: prefix_group_id=False
    # with manually-prefixed child task ids. Mixing prefix_group_id between task groups in
    # the same DAG breaks the MWAA Airflow 3 grid view rendering of the task tree.
    with TaskGroup(group_id=task_id, prefix_group_id=False) as task_group:
        trigger_sync = HightouchTriggerSyncOperator(
            task_id=f"{task_id}_trigger",
            sync_id=sync_id,
            connection_id=connection_id,
            api_version=api_version,
            synchronous=False,
            retries=0,
            **task_kwargs,
        )

        wait_for_sync = HightouchSyncRunSensor(
            task_id=f"{task_id}_wait",
            sync_id=sync_id,
            sync_run_id=trigger_sync.output,
            connection_id=connection_id,
            api_version=api_version,
            error_on_warning=error_on_warning,
            mode="reschedule",
            poke_interval=poke_interval,
            timeout=timeout,
            retries=sensor_retries,
            retry_delay=sensor_retry_delay,
            max_active_tis_per_dag=max_active_tis_per_dag,
            **task_kwargs,
        )

        trigger_sync.set_downstream(wait_for_sync)

    return task_group
