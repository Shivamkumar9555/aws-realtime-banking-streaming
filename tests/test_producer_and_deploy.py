"""Tests for transaction producer, artifact packager, and EMR Serverless deployment helper."""

from __future__ import annotations

import io
import json
import random
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

import deploy_emr_job
import package_spark_job
from banking_core.models import TransactionEvent
from producer.transaction_producer import (
    build_fraud_scenarios,
    build_invalid_dlq_payload,
    build_normal_transaction,
    run_producer,
)


class _StubEMRClient:
    def __init__(self) -> None:
        self.cancelled: list[str] = []
        self.started_payload: dict | None = None

    def get_paginator(self, name: str):
        assert name == "list_job_runs"

        class _Pager:
            def paginate(self, **kwargs):
                del kwargs
                return [
                    {
                        "jobRuns": [
                            {
                                "id": "run-old-1",
                                "name": "realtime-banking-streaming-abc",
                                "state": "RUNNING",
                            },
                            {"id": "run-other", "name": "unrelated-job", "state": "RUNNING"},
                        ]
                    }
                ]

        return _Pager()

    def cancel_job_run(self, applicationId: str, jobRunId: str) -> None:  # noqa: N803
        del applicationId
        self.cancelled.append(jobRunId)

    def get_job_run(self, applicationId: str, jobRunId: str) -> dict:  # noqa: N803
        del applicationId, jobRunId
        return {"jobRun": {"state": "CANCELLED"}}

    def start_job_run(self, **kwargs) -> dict:
        self.started_payload = kwargs
        return {"jobRunId": "run-new-99"}


class TestProducerAndDeploy(unittest.TestCase):
    def test_fraud_scenarios_validate_cleanly(self) -> None:
        rng = random.Random(7)
        normal = build_normal_transaction(rng)
        self.assertGreater(normal.amount, 0)

        scenarios = build_fraud_scenarios(rng)
        self.assertGreaterEqual(len(scenarios), 10)
        for raw in scenarios:
            parsed = TransactionEvent.from_json(raw)
            self.assertTrue(parsed.transaction_id.startswith("TX-"))

    def test_dlq_payload_fails_validation(self) -> None:
        raw_bad = build_invalid_dlq_payload()
        with self.assertRaises(ValueError):
            TransactionEvent.from_json(raw_bad)

    def test_producer_dry_run_emits_valid_json_lines(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            sent = run_producer(
                bootstrap_servers="localhost:9092",
                topic="banking.transactions.raw",
                count=15,
                rate_per_sec=0.0,
                include_fraud=True,
                include_dlq=False,
                dry_run=True,
                seed=42,
                security_protocol="PLAINTEXT",
            )
        lines = [line for line in buf.getvalue().splitlines() if line.strip()]
        self.assertEqual(sent, len(lines))
        self.assertGreater(sent, 15)
        for line in lines:
            self.assertIsInstance(json.loads(line), dict)

    def test_package_spark_job_creates_zip_and_entrypoint(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            zip_path, entry_path = package_spark_job.build_artifacts(Path(tmp))
            self.assertTrue(zip_path.exists())
            self.assertTrue(entry_path.exists())
            self.assertGreater(zip_path.stat().st_size, 1000)

    def test_emr_deploy_cancels_existing_and_submits(self) -> None:
        stub = _StubEMRClient()
        cancelled = deploy_emr_job.cancel_active_jobs(stub, "app-123", "realtime-banking-streaming")
        self.assertEqual(cancelled, ["run-old-1"])

        job_id = deploy_emr_job.submit_streaming_job(
            emr_client=stub,
            application_id="app-123",
            execution_role_arn="arn:aws:iam::123456789012:role/emr-exec",
            job_name="realtime-banking-streaming-test",
            entrypoint_s3_uri="s3://bucket/releases/123/banking_stream_job.py",
            zip_s3_uri="s3://bucket/releases/123/banking_pkg.zip",
            artifacts_bucket="bucket",
            env_vars={"BANKING_ENV": "aws"},
        )
        self.assertEqual(job_id, "run-new-99")
        assert stub.started_payload is not None
        spark_params = stub.started_payload["jobDriver"]["sparkSubmit"]["sparkSubmitParameters"]
        self.assertIn("aws-msk-iam-auth", spark_params)
        self.assertIn("spark.executorEnv.BANKING_ENV=aws", spark_params)


if __name__ == "__main__":
    unittest.main()
