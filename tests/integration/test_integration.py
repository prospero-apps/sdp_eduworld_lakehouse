"""
tests/integration/test_integration.py
 
Exercises the Setup -> Trigger -> Validate flow end-to-end on the live
uat catalog that the bundle deployed. Honoring the frozen Testing Data
Strategy, it feeds in the dedicated generator batch at a fixed seed —
kept apart from the ordinary dev/uat data — which makes outcomes fully
deterministic and lets assertions pin exact numbers rather than ranges.
 
Every seed/--as-of/scale setting and each expected count further down
came from actually executing the generator (data_generator.py runs
standalone, no Databricks runtime required). Reproducibility was
checked too: two separate runs with the same seed and --as-of emitted
byte-for-byte identical output. Nothing here is estimated.
 
Two things remain honestly unresolved: whether the run_now().result()
wait idiom behaves as assumed on databricks-sdk==0.67.0 exactly, and
the "no rows quarantined" expectation further down — that one is
inference from the generator building referential integrity in by
construction, never observed from a real pipeline run. Both are marked
at the points where they matter.
"""
 
import os
import subprocess
 
 
# Exact values from the generator's own docstring example — confirmed
# reproducible via two independent runs producing byte-identical output.
FIXED_SEED = 42
FIXED_AS_OF = "2026-01-01"
GENERATOR_ARGS = [
    "--n-students", "20", "--n-purchases", "50", "--n-courses", "15",
    "--n-clickstream", "200", 
]
 
# Real counts, read from an actual run of data_generator.py at the
# settings above — categories/students/courses/purchases/clickstream are
# direct loop-count arguments (deterministic by construction, no need to
# even run it). purchase_items is the one genuinely data-dependent count 
# (random items-per-purchase) and could only be known by actually running 
# the generator once.
EXPECTED_LANDING_COUNTS = {
    "categories": 6,
    "students": 20,
    "courses": 15,
    "purchases": 50,
    "purchase_items": 101,
    "clickstream": 200
}
 
 
def _generate_fixed_seed_batch(output_dir: str) -> str:
    """
    Runs data_generator.py with the confirmed integration-test seed/as-of
    and scale. Returns the actual batch_0 directory path (the generator
    writes to {output_dir}/batch_0/, not output_dir directly).
    """
    result = subprocess.run(
        [
            "python3", "../../data_generator.py",
            "--batch", "0",
            "--seed", str(FIXED_SEED),
            "--as-of", FIXED_AS_OF,
            "--output-dir", output_dir,
            "--state-file", os.path.join(output_dir, "generator_state.json"),
            *GENERATOR_ARGS,
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, f"data_generator.py failed:\n{result.stderr}"
    return os.path.join(output_dir, "batch_0")
 
 
def _upload_batch_to_landing(workspace_client, batch_dir: str, catalog: str):
    """
    Uploads the generated batch's files into uat's landing volume
    subfolders. Subfolder names match exactly between the generator's
    SUBFOLDERS dict and environment_setup.py's landing structure —
    both already use students_cdc/purchases_cdc/purchase_items_cdc/courses/
    categories/clickstream, so no renaming needed.
    """
    landing_root = f"/Volumes/{catalog}/eduworld/landing"
    for folder in os.listdir(batch_dir):
        local_folder = os.path.join(batch_dir, folder)
        if not os.path.isdir(local_folder):
            continue
        for filename in os.listdir(local_folder):
            local_path = os.path.join(local_folder, filename)
            remote_path = f"{landing_root}/{folder}/{filename}"
            with open(local_path, "rb") as f:
                workspace_client.files.upload(remote_path, f, overwrite=True)
 
 
def _table_count(workspace_client, catalog: str, warehouse_id: str, table: str) -> int:
    result = workspace_client.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        catalog=catalog,
        schema="eduworld",
        statement=f"SELECT COUNT(*) FROM {table}",
        wait_timeout="30s",
    )
    assert result.status.state.value == "SUCCEEDED", f"Query on {table} failed: {result.status.error}"
    return int(result.result.data_array[0][0])
 
 
def test_orchestration_job_end_to_end(
    workspace_client, uat_resource_ids, reset_uat, tmp_path
):
    """
    Setup -> Trigger -> Validate, against uat, using the fixed-seed batch.
    """
 
    # --- Setup ---
    # reset_uat (fixture) has already cleared landing's contents.
    batch_dir = _generate_fixed_seed_batch(str(tmp_path / "it_batch"))
    _upload_batch_to_landing(workspace_client, batch_dir, catalog="uat")
 
    """--- Trigger ---
    pipeline_params on jobs.run_now is hard-blocked for this job — proven
    by two live tests ("Cannot use legacy parameters ... because the job
    has job parameters configured", same error with or without
    job_parameters={}). Notably, pipeline_params isn't even listed among
    the error's "legacy" fields, yet the platform enforces the block
    anyway.

    Workaround: fire full_refresh on each pipeline directly through the
    Pipelines API — a different code path, untouched by the job's
    parameters — in order (transformation needs ingestion's fresh bronze
    first, mirroring stepright_environment_bootstrap). Then run the job
    plainly, no special params: Auto Loader has nothing left to ingest by
    then, so run_ingestion/run_transformation become harmless no-ops while
    dq_check/report get their genuine trigger.

    UNVERIFIED: pipelines.start_update's method/kwarg names and idle-wait
    pattern are unconfirmed on this SDK version — same caveat as
    run_now().result() below."""
    ingestion_update = workspace_client.pipelines.start_update(
        pipeline_id=uat_resource_ids.ingestion_pipeline_id, full_refresh=True
    )
    workspace_client.pipelines.wait_get_pipeline_idle(
        pipeline_id=uat_resource_ids.ingestion_pipeline_id
    )
 
    transformation_update = workspace_client.pipelines.start_update(
        pipeline_id=uat_resource_ids.transformation_pipeline_id, full_refresh=True
    )
    workspace_client.pipelines.wait_get_pipeline_idle(
        pipeline_id=uat_resource_ids.transformation_pipeline_id
    )
 
    run = workspace_client.jobs.run_now(
        job_id=int(uat_resource_ids.orchestration_job_id),
    ).result()
 
    assert run.state.result_state.value == "SUCCESS", (
        f"Orchestration job run did not succeed: "
        f"{run.state.result_state} — {run.state.state_message}"
    )
 
    # --- Validate ---
    catalog = "uat"
 
    """Bronze layer: the raw ingested totals must line up exactly with the
    generated batch — each incoming row has to end up in one of the two
    buckets (valid or quarantined); none may vanish quietly. This
    "conservation" invariant requires no knowledge of how the DQ rules
    work internally — it only asserts no rows go missing — so it holds
    firm however the valid/quarantined split lands."""
    conservation_checks = {
        "categories": EXPECTED_LANDING_COUNTS["categories"],
        "students": EXPECTED_LANDING_COUNTS["students"],
        "courses": EXPECTED_LANDING_COUNTS["courses"],
        "purchases": EXPECTED_LANDING_COUNTS["purchases"],
    }
    for source, expected_total in conservation_checks.items():
        valid = _table_count(workspace_client, catalog, uat_resource_ids.warehouse_id, f"bronze_{source}_valid")
        quarantined = _table_count(workspace_client, catalog, uat_resource_ids.warehouse_id, f"bronze_{source}_quarantined")
        assert valid + quarantined == expected_total, (
            f"bronze_{source}: {valid} valid + {quarantined} quarantined "
            f"= {valid + quarantined}, expected {expected_total} — a row "
            f"was lost somewhere, not just failed validation"
        )
 
    """A reasoned expectation — no live pipeline run has confirmed it yet:
    zero rows in quarantine. Because the generator builds referential
    integrity in by construction (any student_id/course_id cited by a
    purchase exists within that same batch), a referential-integrity DQ rule
    shouldn't ever fire. Range and null checks, though, are invisible to
    this test file. So if the assertion trips in a real run, treat it as
    valuable signal rather than an automatic test bug — either a genuine
    DQ problem surfaced, or a rule this reasoning never anticipated."""
    for source in conservation_checks:
        quarantined = _table_count(workspace_client, catalog, uat_resource_ids.warehouse_id, f"bronze_{source}_quarantined")
        assert quarantined == 0, (
            f"bronze_{source}_quarantined has {quarantined} rows — expected 0 "
            f"given the generator's referential-integrity-by-construction. "
            f"Investigate before assuming this assertion is simply wrong."
        )
 