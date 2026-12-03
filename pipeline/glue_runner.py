"""Start the AWS Glue transform job for one partition and wait for it to finish."""
from __future__ import annotations

import logging
import time

import boto3

from pipeline.config import Settings

log = logging.getLogger(__name__)

TERMINAL_STATES = {"SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT", "ERROR"}


def run_glue_job(settings: Settings, ds: str, poll_seconds: int = 30, timeout_seconds: int = 3600) -> str:
    glue = boto3.client("glue", region_name=settings.aws_region)
    run_id = glue.start_job_run(
        JobName=settings.glue_job_name,
        Arguments={
            "--S3_BUCKET": settings.s3_bucket,
            "--RAW_PREFIX": settings.raw_prefix,
            "--PROCESSED_PREFIX": settings.processed_prefix,
            "--PARTITION_DATE": ds,
        },
    )["JobRunId"]
    log.info("Started Glue job %s run %s for %s", settings.glue_job_name, run_id, ds)

    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        run = glue.get_job_run(JobName=settings.glue_job_name, RunId=run_id)["JobRun"]
        state = run["JobRunState"]
        if state in TERMINAL_STATES:
            if state != "SUCCEEDED":
                raise RuntimeError(f"Glue run {run_id} ended in {state}: {run.get('ErrorMessage')}")
            log.info("Glue run %s succeeded in %ss", run_id, run.get("ExecutionTime"))
            return run_id
        time.sleep(poll_seconds)
    raise TimeoutError(f"Glue run {run_id} did not finish within {timeout_seconds}s")
