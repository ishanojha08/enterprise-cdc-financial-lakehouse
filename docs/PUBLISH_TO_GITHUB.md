# Publish this repository to GitHub

The delivered ZIP is a GitHub-ready source tree; it is **not** automatically
published to any GitHub account. Extract it before starting the commands below.

## 1. Review and personalize

1. Read `README.md`, `SECURITY.md`, and `docs/VALIDATION.md`.
2. Replace the README `YOUR_REPOSITORY_URL` placeholder after creating your repo.
3. Verify that no personal, employer-owned or proprietary data is present.
4. Run `make test`, `make demo`; if Docker is available, complete the full
   end-to-end checklist and record successful integration outcomes.
5. Replace placeholder contributor details in `LICENSE` as appropriate.

## 2. Create a public repository

Create a new **empty** GitHub repository named `enterprise-cdc-lakehouse`.
Do not initialize it with an additional README, .gitignore or license because
this source tree already provides those files.

## 3. Commit and push

```bash
cd enterprise-cdc-lakehouse
git init
git branch -M main
git add .
git status                         # review the staged files
git commit -m "feat: scaffold enterprise CDC lakehouse lab"
git remote add origin https://github.com/YOUR_USERNAME/enterprise-cdc-lakehouse.git
git push -u origin main
```

GitHub will require account authentication through your normal `git` credential
manager or GitHub CLI. Never paste an access token into the source code.

## 4. Make it credible to technical reviewers

- Add a short demo video showing source mutations, Kafka topics and successful
  reconciliation, *after the distributed integration has passed*.
- Include a screenshot of the Iceberg tables and a passed validation output.
- Add an architecture diagram (Mermaid is included in README already).
- Use GitHub Issues/Projects to track remaining operational work.
- Publish only measured benchmark results with a documented machine spec.
- Keep the test coverage and limitations sections visible; do not present
  optional/development-only code as an operating production deployment.

## Suggested GitHub topics

`data-engineering`, `change-data-capture`, `debezium`, `kafka`, `pyspark`,
`apache-iceberg`, `postgresql`, `data-lakehouse`, `data-quality`, `python`.
