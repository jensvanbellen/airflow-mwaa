"""
Airflow plugins for the data platform.

This module:
1. Patches third-party packages for Airflow 3.x compatibility
2. Registers custom Slack webhook operators
"""

from __future__ import absolute_import
from __future__ import division
from __future__ import print_function

import sys
from pathlib import Path


# =============================================================================
# Patch third-party packages for Airflow 3.x compatibility
# This runs when plugins are loaded, AFTER packages are installed
# =============================================================================
def _patch_packages_for_airflow3():
    """Patch third-party packages for Airflow 3.x compatibility."""

    def get_all_site_packages():
        """Find all site-packages directories, including MWAA user packages."""
        site_packages_dirs = []

        # MWAA-specific user packages location (highest priority)
        mwaa_paths = [
            Path("/usr/local/airflow/.local/lib/python3.12/site-packages"),
            Path("/usr/local/airflow/.local/lib/python3.11/site-packages"),
        ]
        for mwaa_path in mwaa_paths:
            if mwaa_path.exists() and mwaa_path not in site_packages_dirs:
                site_packages_dirs.append(mwaa_path)

        # Also check sys.path for any other site-packages directories
        for path in sys.path:
            p = Path(path)
            if "site-packages" in path and p.exists() and p not in site_packages_dirs:
                site_packages_dirs.append(p)

        return site_packages_dirs

    def patch_file(file_path: Path, old_text: str, new_text: str) -> bool:
        """Patch a file by replacing old_text with new_text."""
        if not file_path.exists():
            return False

        content = file_path.read_text()
        if old_text not in content:
            # Already patched or pattern not found
            return new_text in content or (new_text == "" and old_text not in content)

        new_content = content.replace(old_text, new_text)
        file_path.write_text(new_content)
        print(f"[airflow3-compat-plugin] Patched: {file_path}")
        return True

    all_site_packages = get_all_site_packages()
    if not all_site_packages:
        return

    # Define patches for each package
    hightouch_patches = [
        ("from airflow.utils.decorators import apply_defaults\n", ""),
        ("    @apply_defaults\n", ""),
        # Airflow 3.x calls get_link(operator, ti_key=...) — the old signature only
        # accepts `dttm`, causing TypeError. Accept **kwargs to stay compatible with
        # both Airflow 2.x (passes dttm) and 3.x (passes ti_key).
        ("    def get_link(self, operator, dttm):\n", "    def get_link(self, operator, dttm=None, **kwargs):\n"),
        ('        return "https://app.hightouch.io"\n', '        return "https://app.hightouch.com"\n'),
    ]
    mcd_patches = [
        ("from airflow import AirflowException", "from airflow.exceptions import AirflowException"),
    ]
    fivetran_patches = [
        ("from airflow.utils.decorators import apply_defaults\n", ""),
        ("    @apply_defaults\n", ""),
    ]
    # fivetran_provider_async has the same get_link incompatibility as Hightouch:
    # Airflow 3.x calls get_link(operator, ti_key=...) but the provider only accepts dttm.
    fivetran_async_patches = [
        ("    def get_link(self, operator, dttm):\n", "    def get_link(self, operator, dttm=None, **kwargs):\n"),
    ]

    # Apply patches to all site-packages directories
    for site_packages in all_site_packages:
        # Patch airflow-mcd
        mcd_file = site_packages / "airflow_mcd" / "operators" / "circuit_breaker_operators.py"
        for old_text, new_text in mcd_patches:
            patch_file(mcd_file, old_text, new_text)

        # Patch airflow-provider-hightouch
        for subpath in ["operators/hightouch.py", "sensors/hightouch.py"]:
            ht_file = site_packages / "airflow_provider_hightouch" / subpath
            for old_text, new_text in hightouch_patches:
                patch_file(ht_file, old_text, new_text)

        # Patch airflow-provider-fivetran (sync version) if installed
        for subpath in ["operators/fivetran.py", "sensors/fivetran.py"]:
            fv_file = site_packages / "fivetran_provider" / subpath
            if fv_file.exists():
                for old_text, new_text in fivetran_patches:
                    patch_file(fv_file, old_text, new_text)

        # Patch airflow-provider-fivetran-async: RegistryLink.get_link uses old dttm
        # signature; Airflow 3.x passes ti_key instead, causing TypeError at task finalize.
        fv_async_file = site_packages / "fivetran_provider_async" / "operators.py"
        if fv_async_file.exists():
            for old_text, new_text in fivetran_async_patches:
                patch_file(fv_async_file, old_text, new_text)


# Run patching when this module is imported (plugin load time)
_patch_packages_for_airflow3()
