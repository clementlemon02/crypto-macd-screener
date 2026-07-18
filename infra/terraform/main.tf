# Terraform skeleton for a cloud deploy target (Phase 4).
#
# Mirrors the local docker-compose services onto managed equivalents so the same
# code runs in the cloud. Left as a documented scaffold — `terraform apply` is not
# part of the local showcase. Swap the provider block for your target cloud.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

provider "aws" {
  region = var.region
}

# Lakehouse object store (Iceberg data + metadata).
resource "aws_s3_bucket" "lakehouse" {
  bucket = "crypto-macd-lakehouse"
}

# Serving DB — managed Postgres/Timescale-equivalent.
# resource "aws_db_instance" "timescale" { ... }

# Streaming — managed Kafka (MSK) or Redpanda Cloud.
# resource "aws_msk_cluster" "candles" { ... }

# Compute — EMR/Glue for Spark backtests, ECS/Fargate for the ingestion service.
# resource "aws_ecs_service" "ingestion" { ... }

output "lakehouse_bucket" {
  value = aws_s3_bucket.lakehouse.bucket
}
