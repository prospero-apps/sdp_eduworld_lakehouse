"""
Real-time DQ alerting — thin event hook wrapper for eduworld-ingestion-pipeline.
Must live in pipeline source (transformations/), since @dp.on_event_hook only
registers when this module is executed by the pipeline; the actual logic lives
in utilities/dq_alert_logic.py. Keys off flow_progress events (STABLE maturity
level only — if that changes, the hook fails silent) and is disabled after 3
consecutive exceptions so a broken hook can't block others.
"""

from pyspark import pipelines as dp

from utilities.dq_alert_logic import check_expectations_and_alert


@dp.on_event_hook(max_allowable_consecutive_failures=3)
def dq_expectation_alert_hook(event: dict) -> None:
    check_expectations_and_alert(event, pipeline_label="transformation")
