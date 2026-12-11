# Simulated cutover engagement

A small contracts desk keeps customer, agreement and payment-reference tables in a local SQLite database. Engineering wants to migrate the data into PostgreSQL without letting default affinity conversions round the customer balances.

Interview the source owner about existing data quirks, implicit defaults, attachment sizes, identity generation and allowed downtime. Inspect the source read-only and agree on mappings before execution. Have an independent reviewer compare representative rows and validate both relationship and precision rules. Review blockers such as triggers separately with the application team.

Use a dry run in an unused local schema, then apply the exact confirmed plan. Simulate a stopped worker during a batch and check that the target ledger resumes from the prior commit. Before cutover, compare key and value digests. For a short final synchronization window, capture a fresh source snapshot, review change counts and explicitly confirm any deletions. Application writes and network cutover are covered by the team's own change process.

## Technical walkthrough

Show a text decimal that becomes PostgreSQL exact numeric, then explain why the frozen source is separate from the live data. Walk through a PostgreSQL transaction committing a batch and its checkpoint, a later full row comparison, and a deliberately stale destination. Explain which differences a snapshot-based CDC mechanism can reconstruct and which intermediate events it cannot observe.

- Implemented typed SQLite-to-PostgreSQL migration with a read-only frozen source, native target batch recovery and row-level reconciliation.
- Verified precise decimal conversion, cyclic and composite relationships, retained checkpoints after abrupt exit, and explicitly approved snapshot deletions.
