"""Deploy and restart the PySpark streaming job on AWS EMR Serverless."""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path
from typing import Any

ACTIVE_STATES = {"SUBMITTED", "PENDING", "SCHEDULED", "RUNNING"}


def cancel_active_jobs(
    client: Any,
    application_id: str,
    job_name_prefix: str,
    wait_seconds: int = 120,
) -> list[str]:
    """Cancel active streaming runs matching prefix to avoid checkpoint lock conflicts."""
    # Find active streaming jobs for this app and ask EMR to stop them cleanly.
    cancelled_ids: list[str] = []
    paginator = client.get_paginator("list_job_runs")
    for page in paginator.paginate(
        applicationId=application_id,
        states=list(ACTIVE_STATES),
    ):
        for run in page.get("jobRuns", []):
            if run.get("name", "").startswith(job_name_prefix):
                run_id = run["id"]
                print(f"Cancelling existing EMR Serverless job run: {run_id} ({run.get('state')})")
                client.cancel_job_run(applicationId=application_id, jobRunId=run_id)
                cancelled_ids.append(run_id)

    # Wait until the old job fully stops so two Spark jobs don't lock the same S3 checkpoint.
    deadline = time.time() + wait_seconds
    for run_id in cancelled_ids:
        while time.time() < deadline:
            resp = client.get_job_run(applicationId=application_id, jobRunId=run_id)
            state = resp["jobRun"]["state"]
            if state in {"CANCELLED", "SUCCESS", "FAILED"}:
                print(f"Job run {run_id} reached terminal state: {state}")
                break
            time.sleep(5)
    return cancelled_ids


def upload_artifacts(
    s3_client: Any,
    bucket: str,
    release_prefix: str,
    dist_dir: Path,
) -> tuple[str, str]:
    """Upload packaged zip and entrypoint script to S3 artifacts bucket."""
    entrypoint_local = dist_dir / "banking_stream_job.py"
    zip_local = dist_dir / "banking_pkg.zip"

    entrypoint_key = f"{release_prefix}/banking_stream_job.py"
    zip_key = f"{release_prefix}/banking_pkg.zip"

    s3_client.upload_file(str(entrypoint_local), bucket, entrypoint_key)
    s3_client.upload_file(str(zip_local), bucket, zip_key)

    entrypoint_s3 = f"s3://{bucket}/{entrypoint_key}"
    zip_s3 = f"s3://{bucket}/{zip_key}"
    print(f"Uploaded {entrypoint_s3} and {zip_s3}")
    return entrypoint_s3, zip_s3


def build_spark_submit_parameters(
    zip_s3_uri: str,
    env_vars: dict[str, str],
) -> str:
    """Construct EMR Serverless sparkSubmitParameters including Kafka & MSK IAM jars."""
    packages = (
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
        "software.amazon.msk:aws-msk-iam-auth:2.2.0"
    )
    parts = [
        f"--py-files {zip_s3_uri}",
        f"--packages {packages}",
        "--conf spark.dynamicAllocation.enabled=false",
        "--conf spark.executor.instances=2",
        "--conf spark.executor.cores=2",
        "--conf spark.executor.memory=4G",
        "--conf spark.driver.cores=2",
        "--conf spark.driver.memory=4G",
    ]
    # Pass runtime settings to both the Spark driver and all worker executors.
    for key, value in sorted(env_vars.items()):
        parts.append(f"--conf spark.emr-serverless.driverEnv.{key}={value}")
        parts.append(f"--conf spark.executorEnv.{key}={value}")
    return " ".join(parts)


def submit_streaming_job(
    emr_client: Any,
    application_id: str,
    execution_role_arn: str,
    job_name: str,
    entrypoint_s3_uri: str,
    zip_s3_uri: str,
    artifacts_bucket: str,
    env_vars: dict[str, str],
) -> str:
    """Start EMR Serverless streaming job and return the new jobRunId."""
    spark_params = build_spark_submit_parameters(zip_s3_uri, env_vars)
    response = emr_client.start_job_run(
        applicationId=application_id,
        executionRoleArn=execution_role_arn,
        name=job_name,
        executionTimeoutMinutes=0,
        jobDriver={
            "sparkSubmit": {
                "entryPoint": entrypoint_s3_uri,
                "entryPointArguments": ["--env", "aws"],
                "sparkSubmitParameters": spark_params,
            }
        },
        configurationOverrides={
            "monitoringConfiguration": {
                "s3MonitoringConfiguration": {
                    "logUri": f"s3://{artifacts_bucket}/emr-logs/",
                }
            }
        },
    )
    job_run_id = response["jobRunId"]
    print(f"Submitted EMR Serverless jobRunId={job_run_id} on application={application_id}")
    return job_run_id


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Deploy banking streaming job to EMR Serverless")
    parser.add_argument("--application-id", required=True)
    parser.add_argument("--execution-role-arn", required=True)
    parser.add_argument("--artifacts-bucket", required=True)
    parser.add_argument("--lakehouse-bucket", required=True)
    parser.add_argument("--msk-bootstrap-brokers", required=True)
    parser.add_argument("--alerts-table", required=True)
    parser.add_argument("--account-risk-table", required=True)
    parser.add_argument("--release-id", default=os.getenv("GITHUB_SHA", "manual"))
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "us-east-1"))
    parser.add_argument("--dist-dir", default="dist")
    return parser.parse_args()


def main() -> None:
    import boto3

    args = parse_args()
    s3_client = boto3.client("s3", region_name=args.region)
    emr_client = boto3.client("emr-serverless", region_name=args.region)

    release_prefix = f"releases/{args.release_id[:12]}"
    entrypoint_s3, zip_s3 = upload_artifacts(
        s3_client=s3_client,
        bucket=args.artifacts_bucket,
        release_prefix=release_prefix,
        dist_dir=Path(args.dist_dir),
    )

    job_prefix = "realtime-banking-streaming"
    cancel_active_jobs(emr_client, args.application_id, job_prefix)

    env_vars = {
        "BANKING_ENV": "aws",
        "AWS_REGION": args.region,
        "KAFKA_BOOTSTRAP_SERVERS": args.msk_bootstrap_brokers,
        "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
        "KAFKA_AUTH_MODE": "IAM",
        "S3_RAW_PATH": f"s3://{args.lakehouse_bucket}/bronze",
        "S3_SILVER_PATH": f"s3://{args.lakehouse_bucket}/silver",
        "S3_GOLD_PATH": f"s3://{args.lakehouse_bucket}/gold",
        "CHECKPOINT_BASE_PATH": f"s3://{args.lakehouse_bucket}/checkpoints",
        "DYNAMODB_ALERTS_TABLE": args.alerts_table,
        "DYNAMODB_ACCOUNT_RISK_TABLE": args.account_risk_table,
    }

    submit_streaming_job(
        emr_client=emr_client,
        application_id=args.application_id,
        execution_role_arn=args.execution_role_arn,
        job_name=f"{job_prefix}-{args.release_id[:8]}",
        entrypoint_s3_uri=entrypoint_s3,
        zip_s3_uri=zip_s3,
        artifacts_bucket=args.artifacts_bucket,
        env_vars=env_vars,
    )


if __name__ == "__main__":
    main()
