output "vpc_id" {
  description = "VPC ID hosting MSK and EMR Serverless."
  value       = aws_vpc.main.id
}

output "msk_cluster_arn" {
  description = "Amazon MSK cluster ARN."
  value       = aws_msk_cluster.banking.arn
}

output "msk_bootstrap_brokers_sasl_iam" {
  description = "Bootstrap broker endpoints for IAM-authenticated MSK clients."
  value       = aws_msk_cluster.banking.bootstrap_brokers_sasl_iam
}

output "s3_lakehouse_bucket" {
  description = "S3 bucket storing Bronze, Silver, Gold tables and Spark checkpoints."
  value       = aws_s3_bucket.lakehouse.bucket
}

output "s3_artifacts_bucket" {
  description = "S3 bucket storing packaged PySpark artifacts and EMR Serverless logs."
  value       = aws_s3_bucket.artifacts.bucket
}

output "glue_database_name" {
  description = "AWS Glue Catalog database for querying lakehouse Parquet tables via Athena."
  value       = aws_glue_catalog_database.lakehouse.name
}

output "dynamodb_alerts_table" {
  description = "DynamoDB table storing real-time fraud alerts."
  value       = aws_dynamodb_table.fraud_alerts.name
}

output "dynamodb_account_risk_table" {
  description = "DynamoDB table storing current per-account risk status."
  value       = aws_dynamodb_table.account_risk.name
}

output "emr_application_id" {
  description = "EMR Serverless Spark application ID."
  value       = aws_emrserverless_application.banking_spark.id
}

output "emr_execution_role_arn" {
  description = "Least-privilege IAM execution role ARN used by EMR Serverless jobs."
  value       = aws_iam_role.emr_execution_role.arn
}

output "github_actions_deploy_role_arn" {
  description = "GitHub OIDC IAM role ARN to configure as AWS_DEPLOY_ROLE_ARN secret in GitHub."
  value       = aws_iam_role.github_actions_deploy.arn
}
