# Optional AWS provisioning example. NOT wired into local Iceberg REST catalog.
resource "aws_s3_bucket" "lakehouse_archive" {
  bucket        = var.bucket_name
  force_destroy = false
  tags = {
    Project     = "enterprise-cdc-lakehouse"
    Environment = var.environment
  }
}

resource "aws_s3_bucket_public_access_block" "archive" {
  bucket                  = aws_s3_bucket.lakehouse_archive.id
  block_public_acls       = true
  ignore_public_acls      = true
  block_public_policy     = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "archive" {
  bucket = aws_s3_bucket.lakehouse_archive.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "archive" {
  bucket = aws_s3_bucket.lakehouse_archive.id
  versioning_configuration {
    status = "Enabled"
  }
}
