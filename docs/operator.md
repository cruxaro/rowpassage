# Operator guide

Install the candidate wheel into a fresh uv environment after checking the release SHA-256 manifest.

```sh
uv venv --python 3.12
uv pip sync --require-hashes rowpassage-runtime.txt
uv pip install --no-deps rowpassage-0.1.0rc1-py3-none-any.whl
source .venv/bin/activate
```

From a source checkout, run `uv sync --locked` and prefix commands with `uv run --locked`.

Provide a PostgreSQL database on a local Unix socket or numeric loopback. Use a dedicated account with permission to create the new migration schema in that database. Set `ROWPASSAGE_DSN` as a libpq connection string using environment controls. Keep it out of the migration workspace and shared logs. A local test database should run independently of production clients. The verification suite provisions and stops its own isolated native cluster.

```sh
rowpassage demo legacy.sqlite --mapping mapping.json
rowpassage inspect legacy.sqlite
rowpassage plan legacy.sqlite work --schema rp_demo --mapping mapping.json
rowpassage serve work
```

At [the evidence workbench](http://127.0.0.1:8042), inspect type profiles, load order, foreign keys, and plan digest. The server only opens saved reports. Use the CLI to connect to PostgreSQL.

```sh
rowpassage dry-run work
rowpassage apply work --confirm PLAN_DIGEST
rowpassage verify work
```

The dry run performs destination DDL, mapped inserts, constraints and reconciliation under rollback. Applying creates an unused `rp_` schema. A failed batch leaves the prior stable-key checkpoint. Rerun the same confirmed command against the same destination and workspace to resume. Each command records the most recent report and a timestamped copy in `work/evidence`.

For a later source snapshot:

```sh
rowpassage capture work legacy.sqlite
rowpassage preview work CAPTURE_DIGEST
rowpassage sync work CAPTURE_DIGEST --confirm PLAN_DIGEST
rowpassage verify work
```

If the preview contains deletions you intend to apply, supply `--confirm-delete CAPTURE_DIGEST` on the sync command. An older capture cannot replace an accepted newer snapshot. Use the exported plan, reconciliation hashes and bounded key samples when investigating a difference. Restore the complete workspace and its frozen snapshots alongside the target schema to resume from a backup. Keep snapshots in restricted storage.
