terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
  }

  # For CI/CD, initialize with remote S3 state:
  # terraform init -backend-config="bucket=<tfstate-bucket>" -backend-config="key=banking-streaming/terraform.tfstate" -backend-config="region=us-east-1"
  # backend "s3" {}
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = local.common_tags
  }
}
