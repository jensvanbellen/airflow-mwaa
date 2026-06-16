from datetime import datetime
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from airflow.exceptions import AirflowException
from airflow.sdk import dag
from operators.hightouch import HIGHTOUCH_SYNC_RUN_ID_XCOM_KEY
from operators.hightouch import HightouchSyncRunSensor
from operators.hightouch import HightouchTriggerSyncAndPollSensor
from operators.hightouch import build_hightouch_sync_task_group


def _sync_run_details(status: str):
    return {
        "id": "run-123",
        "plannedRows": {},
        "successfulRows": {},
        "failedRows": {},
        "status": status,
        "completionRatio": 1 if status == "success" else 0,
        "error": "sync failed" if status == "failed" else None,
    }


@patch("operators.hightouch.HightouchHook")
def test_hightouch_sync_run_sensor_succeeds_on_success(mock_hook):
    hook = MagicMock()
    hook.get_sync_run_details.return_value = [_sync_run_details("success")]
    mock_hook.return_value = hook

    sensor = HightouchSyncRunSensor(task_id="wait", sync_id="sync-123", sync_run_id="run-123")

    assert sensor.poke({}) is True


@patch("operators.hightouch.HightouchHook")
def test_hightouch_sync_run_sensor_keeps_polling_pending_status(mock_hook):
    hook = MagicMock()
    hook.get_sync_run_details.return_value = [_sync_run_details("processing")]
    mock_hook.return_value = hook

    sensor = HightouchSyncRunSensor(task_id="wait", sync_id="sync-123", sync_run_id="run-123")

    assert sensor.poke({}) is False


@patch("operators.hightouch.HightouchHook")
def test_hightouch_sync_run_sensor_fails_terminal_error_status(mock_hook):
    hook = MagicMock()
    hook.get_sync_run_details.return_value = [_sync_run_details("failed")]
    mock_hook.return_value = hook

    sensor = HightouchSyncRunSensor(task_id="wait", sync_id="sync-123", sync_run_id="run-123")

    with pytest.raises(AirflowException, match="sync failed"):
        sensor.poke({})


@patch("operators.hightouch.HightouchHook")
def test_hightouch_sync_run_sensor_allows_warning_by_default(mock_hook):
    hook = MagicMock()
    hook.get_sync_run_details.return_value = [_sync_run_details("warning")]
    mock_hook.return_value = hook

    sensor = HightouchSyncRunSensor(task_id="wait", sync_id="sync-123", sync_run_id="run-123")

    assert sensor.poke({}) is True


@patch("operators.hightouch.HightouchHook")
def test_hightouch_sync_run_sensor_fails_warning_when_configured(mock_hook):
    hook = MagicMock()
    hook.get_sync_run_details.return_value = [_sync_run_details("warning")]
    mock_hook.return_value = hook

    sensor = HightouchSyncRunSensor(
        task_id="wait",
        sync_id="sync-123",
        sync_run_id="run-123",
        error_on_warning=True,
    )

    with pytest.raises(AirflowException, match="warning"):
        sensor.poke({})


@patch("operators.hightouch.HightouchHook")
def test_hightouch_sync_run_sensor_warns_and_keeps_polling_unknown_status(mock_hook, caplog):
    hook = MagicMock()
    hook.get_sync_run_details.return_value = [_sync_run_details("paused")]
    mock_hook.return_value = hook

    sensor = HightouchSyncRunSensor(task_id="wait", sync_id="sync-123", sync_run_id="run-123")

    assert sensor.poke({}) is False
    assert "Unexpected status paused" in caplog.text


@patch("operators.hightouch.HightouchHook")
def test_hightouch_trigger_and_poll_sensor_starts_once_and_persists_run_id(mock_hook):
    hook = MagicMock()
    hook.start_sync.return_value = "run-123"
    hook.get_sync_run_details.return_value = [_sync_run_details("success")]
    mock_hook.return_value = hook
    task_instance = MagicMock()
    task_instance.task_id = "run_hightouch.run"
    task_instance.xcom_pull.return_value = None

    sensor = HightouchTriggerSyncAndPollSensor(task_id="run", sync_id="sync-123")

    assert sensor.poke({"ti": task_instance}) is True
    task_instance.xcom_pull.assert_called_once_with(
        task_ids="run_hightouch.run",
        key=HIGHTOUCH_SYNC_RUN_ID_XCOM_KEY,
    )
    hook.start_sync.assert_called_once_with(sync_id="sync-123")
    task_instance.xcom_push.assert_called_once_with(key=HIGHTOUCH_SYNC_RUN_ID_XCOM_KEY, value="run-123")


@patch("operators.hightouch.HightouchHook")
def test_hightouch_trigger_and_poll_sensor_uses_persisted_run_id(mock_hook):
    hook = MagicMock()
    hook.get_sync_run_details.return_value = [_sync_run_details("success")]
    mock_hook.return_value = hook
    task_instance = MagicMock()
    task_instance.task_id = "run_hightouch.run"
    task_instance.xcom_pull.return_value = "run-123"

    sensor = HightouchTriggerSyncAndPollSensor(task_id="run", sync_id="sync-123")

    assert sensor.poke({"ti": task_instance}) is True
    task_instance.xcom_pull.assert_called_once_with(
        task_ids="run_hightouch.run",
        key=HIGHTOUCH_SYNC_RUN_ID_XCOM_KEY,
    )
    hook.start_sync.assert_not_called()
    task_instance.xcom_push.assert_not_called()


def test_hightouch_task_group_passes_concurrency_limit_to_wait_sensor():
    @dag(
        dag_id="test_hightouch_task_group",
        start_date=datetime(2024, 1, 1),
        schedule=None,
        catchup=False,
    )
    def test_dag():
        build_hightouch_sync_task_group(
            task_id="run_hightouch",
            sync_id="sync-123",
            timeout=3600,
            max_active_tis_per_dag=1,
        )

    loaded_dag = test_dag()
    task_ids = [task.task_id for task in loaded_dag.tasks]

    assert "run_hightouch_trigger" in task_ids
    assert "run_hightouch_wait" in task_ids
    wait_task = loaded_dag.get_task("run_hightouch_wait")
    assert isinstance(wait_task, HightouchSyncRunSensor)
    assert wait_task.max_active_tis_per_dag == 1
