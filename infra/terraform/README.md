# Optional private S3 archive bucket

This configuration creates **only** a private, versioned, encrypted S3 bucket.
It does not deploy the Docker Compose infrastructure, use a remote Terraform
backend, install Spark/Kafka, or connect the local Iceberg REST catalog to AWS.

Requirements: AWS credentials, an account with S3 permissions, Terraform >=1.6,
and a globally unique bucket name.

```bash
cd infra/terraform
terraform init
terraform plan -var='bucket_name=YOUR-UNIQUE-BUCKET-NAME'
terraform apply -var='bucket_name=YOUR-UNIQUE-BUCKET-NAME'
terraform destroy -var='bucket_name=YOUR-UNIQUE-BUCKET-NAME'
```

S3 and other AWS resources may incur charges. Never commit `.tfstate`, `.tfvars`
or credentials. For team usage, configure a remote encrypted backend and
least-privilege IAM before deploying.
