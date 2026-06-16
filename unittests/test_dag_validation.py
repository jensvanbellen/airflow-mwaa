import glob
import importlib.util
import os
import sys
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock
from unittest.mock import patch


class TestDagValidation(unittest.TestCase):
    LOAD_SECOND_THRESHOLD = 2  # seconds

    def _setup_aws_mocks(self, mock_session, mock_resource, mock_client, mock_variable_get):
        """Set up AWS and Airflow Variable mocks."""
        mock_variable_get.return_value = "test_value"

        mock_ssm_client = MagicMock()
        mock_sm_client = MagicMock()

        mock_ssm_client.get_parameter.return_value = {"Parameter": {"Value": "test-value"}}
        mock_sm_client.get_secret_value.return_value = {"SecretString": '{"task_definition": "test-task", "container_name": "test-container"}'}

        def mock_boto3_client(service_name, *args, **kwargs):
            if service_name == "ssm":
                return mock_ssm_client
            elif service_name == "secretsmanager":
                return mock_sm_client
            return MagicMock()

        mock_client.side_effect = mock_boto3_client
        mock_resource.return_value = MagicMock()
        mock_session.return_value = MagicMock()

    def _get_dag_files(self):
        """Get all Python files in the DAGs directory, excluding _-prefixed dirs."""
        project_root = Path(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        dags_dir = project_root / "dags"

        self.assertTrue(os.path.isdir(dags_dir), f"DAGs directory not found at {dags_dir}")

        dag_files = [
            f
            for f in glob.glob(os.path.join(dags_dir, "**", "*.py"), recursive=True)
            if not any(part.startswith("_") for part in Path(f).relative_to(dags_dir).parts[:-1])
        ]

        self.assertTrue(len(dag_files) > 0, "No DAG files found in the DAGs directory")
        return dag_files

    def _load_dags_from_files(self, dag_files, mock_variable_get, mock_client, mock_resource, mock_session):
        """Load DAG objects from Python files using importlib."""
        self._setup_aws_mocks(mock_session, mock_resource, mock_client, mock_variable_get)

        dags = {}
        load_times = {}

        for dag_file in dag_files:
            dag_name = os.path.basename(dag_file)
            module_name = f"test_dag_load_{dag_name}"

            try:
                spec = importlib.util.spec_from_file_location(module_name, dag_file)
                module = importlib.util.module_from_spec(spec)
                sys.modules[module_name] = module

                start_time = time.monotonic()
                spec.loader.exec_module(module)
                duration = time.monotonic() - start_time

                load_times[dag_file] = duration

                # Extract DAG objects from the module
                for attr_name in dir(module):
                    obj = getattr(module, attr_name)
                    if hasattr(obj, "dag_id") and hasattr(obj, "default_args") and hasattr(obj, "tasks"):
                        # Skip example DAGs
                        if "example" not in obj.dag_id.lower():
                            dags[obj.dag_id] = obj

            except Exception:
                # Import errors are tested in test_dag_imports.py; skip here
                pass
            finally:
                if module_name in sys.modules:
                    del sys.modules[module_name]

        return dags, load_times

    @patch("airflow.models.Variable.get")
    @patch("boto3.client")
    @patch("boto3.resource")
    @patch("boto3.session.Session")
    def test_dag_load_times(self, mock_session, mock_resource, mock_client, mock_variable_get):
        """Verify that DAGs load quickly."""
        dag_files = self._get_dag_files()
        _, load_times = self._load_dags_from_files(dag_files, mock_variable_get, mock_client, mock_resource, mock_session)

        slow_dags = [f for f, duration in load_times.items() if duration > self.LOAD_SECOND_THRESHOLD]

        error_msg = f"The following DAGs take more than {self.LOAD_SECOND_THRESHOLD}s to load: {', '.join(os.path.basename(f) for f in slow_dags)}"
        self.assertEqual(0, len(slow_dags), error_msg)

    @patch("airflow.models.Variable.get")
    @patch("boto3.client")
    @patch("boto3.resource")
    @patch("boto3.session.Session")
    def test_dag_retries(self, mock_session, mock_resource, mock_client, mock_variable_get):
        """Verify that all DAGs have retries set."""
        dag_files = self._get_dag_files()
        dags, _ = self._load_dags_from_files(dag_files, mock_variable_get, mock_client, mock_resource, mock_session)

        missing_retries = []
        for dag_id, dag in dags.items():
            retries = dag.default_args.get("retries", None)
            if retries is None:
                missing_retries.append(dag_id)

        error_msg = f"The following DAGs are missing retry settings: {', '.join(missing_retries)}"
        self.assertEqual(len(missing_retries), 0, error_msg)

    @patch("airflow.models.Variable.get")
    @patch("boto3.client")
    @patch("boto3.resource")
    @patch("boto3.session.Session")
    def test_dag_retry_delays(self, mock_session, mock_resource, mock_client, mock_variable_get):
        """Verify that all DAGs have retry_delay set."""
        dag_files = self._get_dag_files()
        dags, _ = self._load_dags_from_files(dag_files, mock_variable_get, mock_client, mock_resource, mock_session)

        missing_retry_delay = []
        for dag_id, dag in dags.items():
            retry_delay = dag.default_args.get("retry_delay", None)
            if retry_delay is None:
                missing_retry_delay.append(dag_id)

        error_msg = f"The following DAGs are missing retry_delay settings: {', '.join(missing_retry_delay)}"
        self.assertEqual(len(missing_retry_delay), 0, error_msg)

    @patch("airflow.models.Variable.get")
    @patch("boto3.client")
    @patch("boto3.resource")
    @patch("boto3.session.Session")
    def test_dag_count(self, mock_session, mock_resource, mock_client, mock_variable_get):
        """Verify that we have a reasonable number of DAGs."""
        dag_files = self._get_dag_files()
        dags, _ = self._load_dags_from_files(dag_files, mock_variable_get, mock_client, mock_resource, mock_session)

        actual_dag_count = len(dags)

        error_msg = "No DAGs were loaded from the dags directory"
        self.assertGreater(actual_dag_count, 0, error_msg)

        error_msg = f"More DAGs loaded ({actual_dag_count}) than DAG files in the dags directory ({len(dag_files)})"
        self.assertLessEqual(actual_dag_count, len(dag_files), error_msg)
