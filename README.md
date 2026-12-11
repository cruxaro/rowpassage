# RowPassage

RowPassage plans and verifies migrations from SQLite to PostgreSQL. It captures a read-only source snapshot, profiles actual storage types, describes the mapping, and verifies every mapped row against the destination. A failed batch resumes from the same PostgreSQL transaction checkpoint.

![Inspecting table dependencies and field mappings before migration](docs/images/plan.png)

Use Python 3.12 and a local PostgreSQL instance. The [operator guide](docs/operator.md) walks through planning, a rolled-back dry run, confirmed execution, and later snapshot-based change capture. The [architecture](docs/architecture.md) and [verification](docs/verification.md) cover expected behavior and unsupported schema features.
