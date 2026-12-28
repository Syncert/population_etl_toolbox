"""Python package artifact-content contracts."""

from __future__ import annotations

import pytest

from tests.support.package_artifacts import _manifest, validate_artifact_names

pytestmark = pytest.mark.unit


def test_package_artifact_contract_accepts_only_runtime_assets() -> None:
    """Covers: ENV-005 — wheel contract requires API, ETL, and runtime SQL."""
    manifest = _manifest()
    names = [
        *list(manifest["required_wheel_modules"]),
        *list(manifest["runtime_sql"]),
    ]
    validate_artifact_names(names, wheel=True)


@pytest.mark.parametrize(
    "leaked", ["apps/web/page.py", "tests/test_app.py", "x/node_modules/y.py"]
)
def test_package_artifact_contract_rejects_non_runtime_files(leaked: str) -> None:
    """Covers: ENV-005 — frontend dependencies and tests cannot leak into artifacts."""
    with pytest.raises(ValueError, match="non-runtime files leaked"):
        validate_artifact_names([leaked], wheel=False)


def test_package_artifact_contract_rejects_manifest_drift() -> None:
    """Covers: ENV-005 — undeclared runtime SQL cannot enter a distribution."""
    manifest = _manifest()
    names = [
        *list(manifest["required_wheel_modules"]),
        *list(manifest["runtime_sql"]),
        "data_ingestion_toolbox/unknown/DDL/unreviewed.sql",
    ]
    with pytest.raises(ValueError, match="runtime SQL manifest mismatch"):
        validate_artifact_names(names, wheel=True)


def test_return_a_identity_seed_is_a_required_wheel_asset() -> None:
    """Covers: ENV-005, ETL-107 — prevent a loader wheel without its crosswalk."""
    manifest = _manifest()
    names = [
        *list(manifest["required_wheel_modules"]),
        *list(manifest["runtime_sql"]),
    ]
    with pytest.raises(ValueError, match="agency_codes.csv"):
        validate_artifact_names(
            [name for name in names if not name.endswith("/agency_codes.csv")],
            wheel=True,
        )
