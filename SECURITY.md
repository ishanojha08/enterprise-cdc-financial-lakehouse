# Security policy

This is a **local development lab**, not a production-hardened deployment.
It uses demonstration passwords and binds management ports to localhost.
It has no TLS, network isolation boundary, production IAM configuration,
secret manager, authentication gateway, or secured Kafka broker.

- Never deploy this Docker Compose file to a publicly reachable host.
- Do not upload real customer, employer, trading, or personally identifiable data.
- Use only synthetic, generated entities and `example.test` addresses.
- Rotate all secrets, require TLS, least-privilege identities, encryption at rest,
  and secured networks before adapting any component for real workloads.
- `.env`, Terraform state, benchmark artifacts, and `.state` are gitignored.
- The Terraform example creates a private S3 bucket, but does not provision
  a hardened production data platform.

If you discover a security issue in a fork, contact the repository maintainer
privately rather than publishing exploitation instructions.
