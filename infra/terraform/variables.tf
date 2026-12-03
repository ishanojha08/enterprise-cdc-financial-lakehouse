variable "aws_region" {
  description = "AWS Region for optional private archive bucket"
  type        = string
  default     = "us-east-1"
}

variable "bucket_name" {
  description = "Globally unique S3 bucket name (required)."
  type        = string
}

variable "environment" {
  type    = string
  default = "portfolio-lab"
}
