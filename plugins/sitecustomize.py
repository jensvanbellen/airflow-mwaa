"""
Runs at Python interpreter startup in every subprocess, including Airflow 3 Task SDK workers.

This file is imported automatically by Python's site module early in every interpreter
startup — before any user code runs. MWAA adds the plugins directory to PYTHONPATH, so
this file is found and executed in all processes, including isolated Task SDK workers.

Why this file exists alongside plugins/__init__.py:
  plugins/__init__.py patches third-party packages via file rewriting, but only runs when
  the Airflow plugin system loads (webserver/scheduler context). Airflow 3's Task SDK runs
  each task in an isolated subprocess that never loads plugins, so those patches don't
  apply there. sitecustomize.py fills that gap by monkey-patching at import time.

Current patches:
  - fivetran_provider_async.operators.RegistryLink.get_link
  - airflow_provider_hightouch HightouchLink.get_link

Airflow 3.x calls get_link(operator, ti_key=...) but these providers only accept
dttm, causing a TypeError during task finalization. Adding **kwargs makes them
forward-compatible with both Airflow 2.x (passes dttm) and 3.x (passes ti_key).
"""

try:
    from fivetran_provider_async import __version__ as _fv_version
    from fivetran_provider_async.operators import RegistryLink as _RegistryLink

    def _patched_get_link(self, operator, dttm=None, **kwargs):
        return f"https://registry.astronomer.io/providers/airflow-provider-fivetran-async/versions/{_fv_version}/modules/{operator.operator_name}"

    _RegistryLink.get_link = _patched_get_link
except Exception:
    pass  # Never break interpreter startup

try:
    from airflow_provider_hightouch.operators.hightouch import HightouchLink as _HightouchOperatorLink

    def _patched_hightouch_get_link(self, operator, dttm=None, **kwargs):
        return "https://app.hightouch.com"

    _HightouchOperatorLink.get_link = _patched_hightouch_get_link
except Exception:
    pass  # Never break interpreter startup

try:
    from airflow_provider_hightouch.sensors.hightouch import HightouchLink as _HightouchSensorLink

    def _patched_hightouch_sensor_get_link(self, operator, dttm=None, **kwargs):
        return "https://app.hightouch.com"

    _HightouchSensorLink.get_link = _patched_hightouch_sensor_get_link
except Exception:
    pass  # Never break interpreter startup
