# Verification

Install PostgreSQL native commands `initdb`, `pg_ctl` and `postgres` on PATH. The tests create a private local socket and use a synthetic legacy database. They stop the isolated server after execution.

```sh
uv sync --locked
uv run --locked ruff check src tests scripts
uv run --locked ruff format --check src tests scripts
uv run --locked pytest -q
uv run --locked python -m scripts.measure
npm ci --ignore-scripts
npm run browser
```

Native integration validates dry-run rollback, test-process death between writes and checkpointing, exact row comparison, stable decimal precision, confirmed deletions, cyclic relationships and external referencing schema drift. The browser suite reads evidence captured from a real migration and checks two views with axe. Use a cached installed Chromium or set `ROWPASSAGE_CHROME` to an installed Chrome binary.

The [benchmark](native-benchmark.json) profiles and migrates 12,000 generated rows, compares them and applies 120 captured changes. It records one observed duration per operation and includes the exact PostgreSQL and SQLite versions. These are isolated same-host results.

Deferred verification includes hosted macOS and Linux runtime coverage. Verify native PostgreSQL startup, the locked wheel, clean install and real migration workflow on both platforms. Windows is unverified.
