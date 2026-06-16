import sys
from pathlib import Path


def _ensure_plugins_path():
    """Mirror MWAA, which adds the plugins directory to PYTHONPATH."""
    project_root = Path(__file__).resolve().parents[1]
    plugins_path = project_root / "plugins"
    if str(plugins_path) not in sys.path:
        sys.path.insert(0, str(plugins_path))


def _patch_packages_for_airflow3():
    """
    Patch third-party packages for Airflow 3.x compatibility.
    This mirrors the patches applied by plugins/__init__.py on MWAA.
    """

    def get_all_site_packages():
        """Find all site-packages directories."""
        site_packages_dirs = []
        for path in sys.path:
            p = Path(path)
            if "site-packages" in path and p.exists() and p not in site_packages_dirs:
                site_packages_dirs.append(p)
        return site_packages_dirs

    def patch_file(file_path: Path, old_text: str, new_text: str) -> bool:
        if not file_path.exists():
            return False
        content = file_path.read_text()
        if old_text not in content:
            return new_text in content or (new_text == "" and old_text not in content)
        file_path.write_text(content.replace(old_text, new_text))
        return True

    all_site_packages = get_all_site_packages()
    if not all_site_packages:
        return

    hightouch_patches = [
        ("from airflow.utils.decorators import apply_defaults\n", ""),
        ("    @apply_defaults\n", ""),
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

        # Patch airflow-provider-fivetran (sync) if installed
        for subpath in ["operators/fivetran.py", "sensors/fivetran.py"]:
            fv_file = site_packages / "fivetran_provider" / subpath
            if fv_file.exists():
                for old_text, new_text in fivetran_patches:
                    patch_file(fv_file, old_text, new_text)


def _ensure_airflow_modules():
    """
    Ensure airflow.models.Variable and airflow.exceptions are available for mocking.

    The Airflow 3.x client package doesn't include server-side modules like
    Variable or AirflowException. We inject lightweight stubs so that
    @patch("airflow.models.Variable.get") can resolve the target path.
    These stubs are replaced by mocks in the actual tests.
    """
    import airflow.models as models

    if not hasattr(models, "Variable"):

        class _StubVariable:
            """Stub for airflow.models.Variable so patch() can resolve the path."""

            @staticmethod
            def get(key, default_var=None):
                return default_var

        models.Variable = _StubVariable

    # Ensure airflow.exceptions exists with AirflowException
    if "airflow.exceptions" not in sys.modules:
        exceptions_mod = type(sys)("airflow.exceptions")

        class AirflowException(Exception):
            pass

        exceptions_mod.AirflowException = AirflowException
        sys.modules["airflow.exceptions"] = exceptions_mod


# Apply patches before importing Airflow modules
_ensure_plugins_path()
_patch_packages_for_airflow3()
_ensure_airflow_modules()
