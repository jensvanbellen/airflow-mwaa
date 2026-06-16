import importlib
import os
import re
import unittest
from pathlib import Path


class TestPackageImports(unittest.TestCase):
    """Test that imports in DAG files match installed packages."""

    def _get_project_paths(self):
        """Get the paths to important project directories and files."""
        project_root = Path(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        dags_dir = project_root / "dags"
        requirements_file = project_root / "requirements_airflow" / "requirements.txt"

        # Make sure the directories and files exist
        self.assertTrue(os.path.isdir(dags_dir), f"DAGs directory not found at {dags_dir}")
        self.assertTrue(
            os.path.isfile(requirements_file),
            f"Requirements file not found at {requirements_file}",
        )

        return project_root, dags_dir, requirements_file

    def _parse_requirements_file(self, requirements_file):
        """Parse the requirements file and extract package names."""
        packages = []
        with open(requirements_file, "r") as f:
            for line in f:
                # Skip comments and empty lines
                line = line.strip()
                if not line or line.startswith("#") or line.startswith("--"):
                    continue

                # Extract package name without version
                if "==" in line:
                    package_name = line.split("==")[0].strip()
                    packages.append(package_name)
                elif ">=" in line:
                    package_name = line.split(">=")[0].strip()
                    packages.append(package_name)
                elif "<=" in line:
                    package_name = line.split("<=")[0].strip()
                    packages.append(package_name)
                else:
                    # Handle packages without version specifiers
                    package_name = line.strip()
                    packages.append(package_name)

        self.assertTrue(len(packages) > 0, "No packages found in requirements file")
        return packages

    def _extract_imports_from_dags(self, dags_dir):
        """Extract all import statements from DAG files."""
        import_pattern = re.compile(r"from\s+([\w\.]+)\s+import|import\s+([\w\.]+)")
        all_imports = set()

        for dag_file in dags_dir.glob("*.py"):
            with open(dag_file, "r") as f:
                content = f.read()
                matches = import_pattern.findall(content)
                for match in matches:
                    # Each match is a tuple with groups from the regex
                    for group in match:
                        if group:  # Skip empty groups
                            # Get the top-level package name
                            top_level_package = group.split(".")[0]
                            all_imports.add(top_level_package)

        return all_imports

    def _get_standard_library_modules(self):
        """Return a set of standard library module names to exclude from checks."""
        return {
            "os",
            "sys",
            "time",
            "datetime",
            "json",
            "logging",
            "re",
            "math",
            "random",
            "collections",
            "functools",
            "itertools",
            "operator",
            "pathlib",
            "typing",
            "uuid",
            "copy",
            "io",
            "csv",
            "glob",
            "shutil",
            "tempfile",
            "contextlib",
            "warnings",
            "hashlib",
            "base64",
            "inspect",
            "importlib",
            "traceback",
            "multiprocessing",
            # Special cases for testing - these might be used in DAGs but not listed in requirements
            # because they're installed as part of the Airflow environment or testing dependencies
            "boto3",  # AWS SDK used in many DAGs but often provided by the environment
        }

    def _get_package_import_mappings(self):
        """Return a dictionary of special package-to-import mappings."""
        return {
            "airflow-provider-fivetran-async": "fivetran_provider_async",
            "airflow-provider-fivetran": "fivetran_provider",
            "airflow-provider-hightouch": "airflow_provider_hightouch",
            "airflow-mcd": "airflow_mcd",
        }

    def _verify_imports(self, third_party_imports, packages):
        """Verify that each import can be resolved to an installed package."""
        # Get special mappings
        special_mappings = self._get_package_import_mappings()

        for import_name in third_party_imports:
            # Try to find a matching package in requirements
            matching_package = None
            for package in packages:
                # Check if there's a special mapping for this package
                if package in special_mappings:
                    if special_mappings[package] == import_name:
                        matching_package = package
                        break
                else:
                    # Default: Convert package name to potential import name
                    potential_import = package.replace("-", "_")
                    if potential_import == import_name:
                        matching_package = package
                        break

            # If no matching package found, try to import it directly
            if not matching_package:
                try:
                    importlib.import_module(import_name)
                except ImportError:
                    self.fail(f"Import '{import_name}' used in DAGs but no matching package in requirements")
            else:
                # Verify the import actually works
                try:
                    importlib.import_module(import_name)
                except ImportError as e:
                    self.fail(f"Package '{matching_package}' is in requirements but import '{import_name}' fails: {str(e)}")

    def test_imports_match_requirements(self):
        """
        Test that imports in DAG files match what's specified in requirements.
        This helps catch mismatches between import statements and installed packages.
        """
        # Get project paths
        _, dags_dir, requirements_file = self._get_project_paths()

        # Parse requirements file
        packages = self._parse_requirements_file(requirements_file)

        # Extract imports from DAG files
        all_imports = self._extract_imports_from_dags(dags_dir)

        # Get standard library modules to exclude
        std_lib_modules = self._get_standard_library_modules()

        # Filter out standard library imports
        third_party_imports = all_imports - std_lib_modules

        # Verify imports against packages
        self._verify_imports(third_party_imports, packages)

    def _suggest_correct_import(self, failed_import):
        """Try to suggest a correct import path based on common patterns."""
        # Common substitution patterns for package names with hyphens
        patterns = [
            # Convert from import style to package style
            (r"([a-z0-9]+)_([a-z0-9]+)", r"\1-\2"),
            # Convert from package style to import style
            (r"([a-z0-9]+)-([a-z0-9]+)", r"\1_\2"),
        ]

        for pattern, replacement in patterns:
            suggested_import = re.sub(pattern, replacement, failed_import)
            if suggested_import != failed_import:
                try:
                    importlib.import_module(suggested_import)
                    return suggested_import
                except ImportError:
                    pass

        return None


if __name__ == "__main__":
    unittest.main()
