# Contributing

1. `make install` once, then work on a branch named `feat/...`, `fix/...` or `chore/...`.
2. Keep each pull request to one concern; stacked PRs name their base in the description.
3. `make lint test` must pass before you open the PR. CI runs the same commands.
4. Every query on a tenant table runs inside a tenant-scoped session (see `usage_metering.db.session`); never query tenant data on a bare connection.
