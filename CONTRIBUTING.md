# Contributing

1. Open an issue explaining the change and its observable acceptance criteria.
2. Create a branch with a focused scope.
3. Run `make test`, `python scripts/check_repo.py`, and (if Docker is installed)
   the integration checklist in `docs/VALIDATION.md`.
4. Include a regression test for changes to CDC ordering, deletes, refunds,
   SCD2 history, or idempotency.
5. Describe the exact benchmark environment; do not submit synthetic throughput
   as if it were a production observation.
6. Never commit credentials or proprietary datasets.

Conventional commit messages are welcome but not mandatory.
