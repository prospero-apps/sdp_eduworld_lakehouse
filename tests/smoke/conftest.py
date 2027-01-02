"""
tests/smoke/conftest.py
 
Fixtures backing the prod smoke test — intentionally its own file,
kept apart from tests/integration/conftest.py rather than folded
into some shared, parameterized conftest. The hard constraints for this
suite: no writes to landing, no full_refresh triggers, and no
assertions pinned to fixed-seed values. Importing integration's
fixtures would have dragged those assumptions along for the ride —
reset_uat's habit of emptying landing, say — and assumptions like that,
aimed at real production data, aren't merely unhelpful; they're outright
hazardous.
"""
 
import json
import subprocess
from dataclasses import dataclass
 
import pytest
from databricks.sdk import WorkspaceClient
 
BUNDLE_DIR = "../../bundle"
TARGET = "prod"
 
 
@dataclass
class ProdResourceIds:
    ingestion_pipeline_id: str
    transformation_pipeline_id: str
    orchestration_job_id: str
    dashboard_id: str
    warehouse_id: str
 
 
@pytest.fixture(scope="session")
def prod_resource_ids() -> ProdResourceIds:
    """
    Identical approach to uat_resource_ids: `databricks bundle summary`
    stands as the definitive record of which resources belong to prod —
    no name searches, no tag lookups. The brace-stripping that handles
    the CLI's habit of printing its installer banner into stdout came
    over verbatim (that quirk is confirmed real and not a quirk of the
    Databricks Terminal alone — details in
    tests/integration/conftest.py).
    """
    result = subprocess.run(
        ["databricks", "bundle", "summary", "--target", TARGET, "--output", "json"],
        cwd=BUNDLE_DIR,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        pytest.fail(
            f"`databricks bundle summary --target {TARGET}` failed — is the "
            f"bundle actually deployed to {TARGET}?\n{result.stderr}"
        )
 
    brace_index = result.stdout.find("{")
    if brace_index == -1:
        pytest.fail(
            f"`databricks bundle summary` produced no JSON at all — full stdout:\n{result.stdout}"
        )
    summary = json.loads(result.stdout[brace_index:])
 
    try:
        resources = summary["resources"]
        return ProdResourceIds(
            ingestion_pipeline_id=resources["pipelines"]["eduworld_ingestion_pipeline"]["id"],
            transformation_pipeline_id=resources["pipelines"]["eduworld_transformation_pipeline"]["id"],
            orchestration_job_id=resources["jobs"]["eduworld_orchestration_job"]["id"],
            dashboard_id=resources["dashboards"]["eduworld_dq_dashboard"]["id"],
            warehouse_id=summary["variables"]["eduworld_warehouse_id"]["value"],
        )
    except KeyError as e:
        pytest.fail(
            f"Unexpected `bundle summary` JSON shape — missing key {e}. "
            f"Full output:\n{json.dumps(summary, indent=2)}"
        )
 
 
@pytest.fixture(scope="session")
def workspace_client() -> WorkspaceClient:
    """
    Unlike dev and uat — which sit together on a single host — prod
    lives in its own distinct workspace. That means this fixture works
    only when DATABRICKS_HOST/TOKEN point squarely at PROD at the time
    the suite runs; under deploy-prod.yml they come from
    DATABRICKS_HOST_PROD/TOKEN_PROD. To run this suite from a laptop,
    those env vars must be set to prod's values on purpose first. No
    target-based host switching exists here, mirroring
    tests/integration's client.
    """
    return WorkspaceClient()

 