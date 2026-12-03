# Real-Time AWS Banking & Fraud Detection Platform

An end-to-end, production-structured real-time banking transaction processing and fraud analytics pipeline powered by **Apache Kafka (Amazon MSK)**, **PySpark Structured Streaming (Amazon EMR Serverless)**, **Amazon S3 Medallion Lakehouse**, **Amazon DynamoDB**, **Terraform**, and **GitHub Actions (OIDC keyless AWS deployment)**.

---

## Architecture

```mermaid
flowchart LR
    P["Banking Channels / Producer<br/>(ATM, POS, Web, Mobile, ACH)"] -->|"JSON Events (key: account_id)"| KRaw["Kafka / Amazon MSK<br/>banking.transactions.raw"]

    KRaw --> Spark["PySpark Structured Streaming<br/>(EMR Serverless / Docker)"]

    Spark -->|"Invalid / Malformed"| KDLQ["Kafka DLQ<br/>banking.transactions.dlq"]
    Spark -->|"Raw Audit Trail"| Bronze["S3 Bronze (Parquet)<br/>/bronze/transactions_raw"]
    Spark -->|"Validated & USD Enriched"| KVal["Kafka<br/>banking.transactions.validated"]
    Spark -->|"Partitioned Clean Records"| Silver["S3 Silver (Parquet)<br/>/silver/transactions_validated"]

    Spark -->|"Single-Tx & 5-Min Window Fraud Rules"| KAlert["Kafka Alerts<br/>banking.fraud.alerts"]
    Spark -->|"Alert Archive"| Gold["S3 Gold (Parquet)<br/>/gold/*"]
    Spark -->|"Low-Latency Lookup & Account Risk"| DDB["Amazon DynamoDB<br/>fraud-alerts & account-risk"]

    Silver --> Glue["AWS Glue Catalog + Athena"]
    Gold --> Glue
```

### Real-Time Fraud Detection Rules
1. **Immediate Single-Transaction Rules (`append` mode):**
   - `HIGH_VALUE_TRANSACTION`: Normalized amount $\ge \$10{,}000$ USD (`CRITICAL` at $\ge \$50{,}000$).
   - `HIGH_VALUE_DIGITAL_WIRE`: Digital (`WEB` / `MOBILE`) wire transfer $\ge \$5{,}000$ USD.
   - `ELEVATED_RISK_JURISDICTION`: Origination from flagged high-risk jurisdictions.
2. **Stateful Sliding-Window Rules (`5 min` window, `1 min` slide, `2 min` watermark):**
   - `VELOCITY_BURST`: $\ge 5$ transactions on the same account within 5 minutes.
   - `STRUCTURING_SUSPICION`: $\ge 3$ sub-$\$10{,}000$ deposits/transfers summing $\ge \$15{,}000$ USD in 5 minutes.
   - `IMPOSSIBLE_TRAVEL`: Activity observed across $\ge 2$ distinct countries within 5 minutes.

---

## Project Structure

```text
.
├── .github/workflows/
│   ├── ci.yml                     # Ruff lint, Pytest + PySpark tests, Terraform validate, Docker build
│   ├── terraform-plan.yml         # PR Terraform plan preview via AWS OIDC
│   ├── infra-deploy.yml           # Manual Terraform plan/apply workflow via AWS OIDC
│   └── cd-aws-deploy.yml          # Package PySpark job & deploy to EMR Serverless via AWS OIDC
├── docs/
│   └── AWS_DEPLOYMENT.md          # Step-by-step AWS OIDC + Terraform + GitHub Actions deployment guide
├── infra/terraform/               # Modular AWS IaC (VPC, MSK IAM, EMR Serverless, S3, DynamoDB, Glue, OIDC)
│   └── environments/              # dev.tfvars and prod.tfvars
├── scripts/
│   ├── package_spark_job.py       # Packages src/ into dist/banking_pkg.zip + entrypoint
│   └── deploy_emr_job.py          # Uploads release artifacts to S3 & restarts EMR Serverless job
├── src/
│   ├── banking_core/              # Canonical event models, validation, FX conversion, fraud rules
│   ├── aws_sinks/                 # Idempotent DynamoDB fraud alerts & account risk state sink
│   ├── streaming/                 # PySpark schemas, Catalyst transformations, Structured Streaming entrypoint
│   ├── producer/                  # Banking event simulator + fraud & DLQ scenario injector
│   └── consumers/                 # Real-time fraud alert Kafka CLI consumer
├── tests/                         # Unit tests, DynamoDB sink tests, and PySpark DataFrame tests
├── Dockerfile
├── docker-compose.yml             # Local Apache Kafka (KRaft), Kafka UI, LocalStack (DynamoDB/S3), Spark
└── Makefile
```

---

## Quick Start (Local Stack with Docker)

### 1. Start Kafka, LocalStack (DynamoDB), Kafka UI, and PySpark Streaming
```bash
cp .env.example .env
docker compose up -d --build
```
- **Kafka UI:** http://localhost:8080
- **Kafka Broker:** `localhost:9092`
- **LocalStack Endpoint:** `http://localhost:4566`

### 2. Stream Simulated Banking Transactions (with Fraud & DLQ Scenarios)
```bash
pip install -r requirements.txt
$env:PYTHONPATH="src"  # PowerShell (or `export PYTHONPATH=src` on Linux/macOS)
python -m producer.transaction_producer --count 60 --rate 5 --include-dlq
```
Or preview payloads without Kafka using `--dry-run`:
```bash
python -m producer.transaction_producer --count 15 --dry-run
```

### 3. Watch Real-Time Fraud Alerts
```bash
python -m consumers.alert_monitor --from-beginning
```

### 4. Inspect LocalStack DynamoDB Account Risk Table
```bash
aws --endpoint-url=http://localhost:4566 dynamodb scan --table-name banking-account-risk
```

---

## Testing & Validation

Run Python unit tests:
```bash
python -m unittest discover -s tests -v
# or with full dev dependencies installed:
pytest
```

Validate Terraform configuration:
```bash
cd infra/terraform
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
```

---

## Deploying to AWS with GitHub Actions (No Root Account Required)

See [docs/AWS_DEPLOYMENT.md](docs/AWS_DEPLOYMENT.md) for the complete setup guide covering:
- Creating an S3 Terraform state backend
- Bootstrapping GitHub OIDC (`aws-actions/configure-aws-credentials@v4`) with least-privilege IAM roles (no static AWS access keys or root credentials)
- Provisioning VPC, Amazon MSK, S3 Lakehouse, DynamoDB, Glue, and EMR Serverless via Terraform
- Automated CI/CD deployment on pushes to `main`
