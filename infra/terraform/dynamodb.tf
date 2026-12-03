resource "aws_dynamodb_table" "fraud_alerts" {
  name         = "${local.name_prefix}-fraud-alerts"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "account_id"
  range_key    = "alert_id"

  attribute {
    name = "account_id"
    type = "S"
  }

  attribute {
    name = "alert_id"
    type = "S"
  }

  attribute {
    name = "severity"
    type = "S"
  }

  attribute {
    name = "detected_at"
    type = "S"
  }

  global_secondary_index {
    name            = "severity-detected-index"
    hash_key        = "severity"
    range_key       = "detected_at"
    projection_type = "ALL"
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled = true
  }
}

resource "aws_dynamodb_table" "account_risk" {
  name         = "${local.name_prefix}-account-risk"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "account_id"

  attribute {
    name = "account_id"
    type = "S"
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled = true
  }
}
