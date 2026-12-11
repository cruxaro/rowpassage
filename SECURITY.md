# Security model

The source is read-only. Destination mutations are restricted to a new schema and a plan-identifying control record. The schema prefix and exact confirmation digest reduce destination mistakes. Deletions require the later snapshot digest explicitly. The data path rejects drift and compares mapped rows before and after captured changes.

SQLite SQL statements use strict allowlisted identifiers and bound data. PostgreSQL uses the driver's identifier composition and bind parameters. Named transformations do not run user-supplied SQL. Configured connection targets are numeric loopback addresses or local sockets and credentials come from the environment. The read-only UI uses a loopback bind, strict Host checks, no inline scripting and a content policy. Plan and verification records can contain sensitive key evidence and inherit the workspace's OS access boundaries.

The application trusts the workstation owner and the local target administrator, who can replace source or destination data. A content digest detects changes against the saved identity. Keep sensitive backups and exports protected and use a dedicated local migration role.
