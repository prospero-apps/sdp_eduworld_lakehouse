"""
tests/integration/conftest.py
 
Common pytest fixtures powering the integration suite, which exercises
the live `uat` catalog produced by a bundle deployment. Tests follow
the frozen Testing Data Strategy — Setup, Trigger, then Validate —
driving everything through the Databricks SDK.
 
Resource identifiers for jobs and pipelines come from `databricks bundle
summary`. We deliberately treat the deployed bundle as the single
source of truth for what belongs to `uat` — analogous to reading
`terraform output` — instead of searching by name or tag. That choice
makes the duplicate-name problem moot: dev and uat live in one
workspace and, intentionally, use exactly the same resource names, so
any after-the-fact disambiguation is a fight we simply decline to have.
"""
 
import json
import subprocess
from dataclasses import dataclass
 
import pytest
from databricks.sdk import WorkspaceClient
 
# Path from tests/integration/ to bundle/ — same ../../ depth convention
# used throughout this project's resource YAML.
BUNDLE_DIR = "../../bundle"
TARGET = "uat"
 
 
@dataclass
class UatResourceIds:
    ingestion_pipeline_id: str
    transformation_pipeline_id: str
    orchestration_job_id: str
    warehouse_id: str
 
 
@pytest.fixture(scope="session")
def uat_resource_ids() -> UatResourceIds:
    """
    Once per test session, looks up the concrete IDs of the resources uat
    actually has deployed, using `databricks bundle summary`. If the
    bundle was never deployed to uat, or if one of the resource keys
    referenced here has drifted out of sync with the bundle's
    resources/*.yml, the fixture aborts loudly on the spot — both count
    as genuine environment problems that ought to halt the suite right
    away, rather than limping on until some opaque SDK "not found"
    error surfaces later.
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
 
    """Running `databricks` from inside the Databricks Terminal re-emits
    its installer banner ("Installing the CLI...", the same one seen all
    over this project's bundle validate/deploy output) to stdout on every
    call, ahead of the JSON payload — observed fact, verified by a real
    JSONDecodeError, not speculation. Cutting stdout at the first '{'
    discards the banner without keying on its exact wording. The fix also
    generalizes beyond this one environment: under CI, where the CLI is
    presumably pre-installed and emits clean JSON, the first brace sits
    at index 0 and the slice is a no-op."""
    brace_index = result.stdout.find("{")
    if brace_index == -1:
        pytest.fail(
            f"`databricks bundle summary` produced no JSON at all — full stdout:\n{result.stdout}"
        )
    summary = json.loads(result.stdout[brace_index:])
 
    # Confirmed against a real `bundle summary` run — resources.pipelines.
    # <key>.id / resources.jobs.<key>.id, plus variables.<name>.value for
    # eduworld_warehouse_id. Previously flagged UNVERIFIED; verified.
    try:
        resources = summary["resources"]
        return UatResourceIds(
            ingestion_pipeline_id=resources["pipelines"]["eduworld_ingestion_pipeline"]["id"],
            transformation_pipeline_id=resources["pipelines"]["eduworld_transformation_pipeline"]["id"],
            orchestration_job_id=resources["jobs"]["eduworld_orchestration_job"]["id"],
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
    Both dev and uat point at the same workspace host — a settled design
    decision — so this fixture never needs to juggle target-specific
    hosts or profiles. The stock credential chain (environment variables
    or a ~/.databrickscfg profile) covers every call this suite makes.
    """
    return WorkspaceClient()
 
 
@pytest.fixture
def reset_uat(workspace_client: WorkspaceClient):
    """
    Setup step: empties landing before each test so a leftover file
    from a prior run can't ride along with the fixed-seed batch.

    Bronze/silver/gold tables are deliberately left alone — truncation
    was tried and fails two independent ways (both verified by real
    errors): Lakeflow materialized views reject TRUNCATE outright
    (EXPECT_TABLE_NOT_VIEW on gold_daily_revenue, and SHOW VIEWS won't
    even flag them), and streaming tables keep Auto Loader's processed-file
    checkpoint separate from the table, so a truncated table still
    reprocesses nothing on a normal incremental run.

    The real reset is the FULL REFRESH fired during the Trigger step in
    test_integration.py (pipeline_params: {full_refresh: true} on
    run_now), which rebuilds materialized views and wipes streaming
    checkpoints in one documented operation. This fixture only guarantees
    landing holds nothing but the fixed-seed batch when that run begins.

    Schema/volume/pipelines/dashboard stay put too — bootstrap-time
    concerns (eduworld_environment_bootstrap), not per-test.
    """
    catalog = TARGET  # "uat" — catalog and target name happen to match here
 
    # Clear the landing volume's contents (not the folders themselves —
    # environment_setup.py already created those, and pipelines expect
    # them to exist).
    landing_root = f"/Volumes/{catalog}/eduworld/landing"
    subfolders = [
        "purchases_cdc", "purchase_items_cdc", "students_cdc",
        "courses", "categories", "clickstream",
    ]
    for folder in subfolders:
        dir_path = f"{landing_root}/{folder}"
        for entry in workspace_client.files.list_directory_contents(dir_path):
            workspace_client.files.delete(f"{dir_path}/{entry.name}")
 
    yield
 