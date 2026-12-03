# AWS Deployment Guide (Terraform + GitHub Actions OIDC)

This project follows AWS security best practices: **never use the AWS root account or long-lived IAM access keys in GitHub Actions**. Instead, GitHub Actions authenticates to AWS using short-lived **OpenID Connect (OIDC)** tokens (`aws-actions/configure-aws-credentials@v4`).

---

## 1. Prerequisites (One-Time AWS Bootstrap)

Sign in using an administrative IAM Identity Center (SSO) role or scoped admin IAM user (not root), and create an S3 bucket for Terraform remote state:

```bash
export AWS_REGION=us-east-1
export TF_STATE_BUCKET="your-unique-banking-tfstate-bucket"

aws s3api create-bucket \
  --bucket "$TF_STATE_BUCKET" \
  --region "$AWS_REGION"

aws s3api put-bucket-versioning \
  --bucket "$TF_STATE_BUCKET" \
  --versioning-configuration Status=Enabled

aws s3api put-public-access-block \
  --bucket "$TF_STATE_BUCKET" \
  --public-access-block-configuration \
    BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
```

---

## 2. Provision Infrastructure with Terraform

Update `github_repository` inside `infra/terraform/environments/dev.tfvars` (and `prod.tfvars`) to match `<your-github-username>/<your-repo-name>`.

Then initialize and apply from `infra/terraform`:

```bash
cd infra/terraform

terraform init \
  -backend-config="bucket=$TF_STATE_BUCKET" \
  -backend-config="key=realtime-banking/dev/terraform.tfstate" \
  -backend-config="region=$AWS_REGION"

terraform plan -var-file="environments/dev.tfvars"
terraform apply -var-file="environments/dev.tfvars"
```

Capture the Terraform outputs:
```bash
terraform output
```

> **Note on existing OIDC provider:** If your AWS account already has an IAM OIDC provider for `https://token.actions.githubusercontent.com`, set `create_github_oidc_provider = false` and pass `existing_github_oidc_provider_arn` in your `.tfvars`.

---

## 3. Configure GitHub Repository Secrets & Variables

In GitHub: **Settings -> Secrets and variables -> Actions**:

### Repository Secrets (from `terraform output`)
| Secret Name | Source Output / Value |
| --- | --- |
| `AWS_DEPLOY_ROLE_ARN` | `github_actions_deploy_role_arn` |
| `AWS_TERRAFORM_ROLE_ARN` | Scoped Terraform CI role ARN (for `terraform-plan.yml` / `infra-deploy.yml`) |
| `TF_STATE_BUCKET` | Your Terraform S3 state bucket name |
| `EMR_APPLICATION_ID` | `emr_application_id` |
| `EMR_EXECUTION_ROLE_ARN` | `emr_execution_role_arn` |
| `S3_ARTIFACTS_BUCKET` | `s3_artifacts_bucket` |
| `S3_LAKEHOUSE_BUCKET` | `s3_lakehouse_bucket` |
| `MSK_BOOTSTRAP_BROKERS` | `msk_bootstrap_brokers_sasl_iam` |

### Repository Variables
| Variable Name | Example Value |
| --- | --- |
| `AWS_REGION` | `us-east-1` |
| `DYNAMODB_ALERTS_TABLE` | `realtime-banking-dev-fraud-alerts` |
| `DYNAMODB_ACCOUNT_RISK_TABLE` | `realtime-banking-dev-account-risk` |

---

## 4. CI/CD Workflows Overview

1. **`.github/workflows/ci.yml`** (runs on every PR and push to `main`):
   - Runs `ruff check`
   - Runs `pytest` (including PySpark DataFrame tests on Ubuntu + Java 17)
   - Verifies `scripts/package_spark_job.py`
   - Runs `terraform fmt -check` & `terraform validate`
   - Verifies Docker image build
2. **`.github/workflows/terraform-plan.yml`** (runs on PRs editing `infra/terraform/**`):
   - Authenticates via OIDC and posts `terraform plan` output
3. **`.github/workflows/infra-deploy.yml`** (`workflow_dispatch`):
   - Manually runs `terraform plan` or `terraform apply` for `dev`, `staging`, or `prod`
4. **`.github/workflows/cd-aws-deploy.yml`** (runs on merges to `main` touching `src/**` or `scripts/**`, or manual dispatch):
   - Packages `dist/banking_pkg.zip` and `dist/banking_stream_job.py`
   - Uploads artifacts to S3 under `releases/<commit-sha>/`
   - Cancels any active streaming run cleanly (preserving S3 checkpoints)
   - Starts the updated PySpark Structured Streaming job on Amazon EMR Serverless

---

## 5. Querying Lakehouse Tables with Amazon Athena

After streaming data lands in S3, run an AWS Glue Crawler on `s3://<s3_lakehouse_bucket>/silver` and `s3://<s3_lakehouse_bucket>/gold` targeting `glue_database_name`, then query via Athena:

```sql
SELECT
  rule_code,
  severity,
  COUNT(*) AS alert_count,
  ROUND(SUM(amount_usd), 2) AS total_flagged_usd
FROM realtime_banking_dev_lakehouse.windowed_alerts
GROUP BY rule_code, severity
ORDER BY alert_count DESC;
```
