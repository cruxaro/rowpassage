import re
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from psycopg import sql

from .plans import read_json, write_json
from .source import MigrationError, apply_mapping, canonical, file_sha, reader, schema, snapshot
from .target import (
    columns,
    encode,
    ident,
    insert,
    lock,
    reconcile,
    save,
    source_rows,
    state,
    table_locks,
)

DIGEST = re.compile(r"[a-f0-9]{64}")


def capture(live, workspace, plan):
    store = workspace / "captures"
    store.mkdir(mode=0o700, exist_ok=True)
    with TemporaryDirectory(dir=store, prefix=".pending-") as temp:
        staged = Path(temp) / "snapshot.sqlite"
        sha = snapshot(live, staged)
        with reader(staged) as conn:
            inspected = apply_mapping(schema(conn), plan["mapping"])
        if (
            inspected["fingerprint"] != plan["source_schema"]
            or inspected["tables"] != plan["tables"]
            or inspected["blockers"]
        ):
            raise MigrationError("live source schema drift detected; prepare a new plan")
        target = store / (sha + ".sqlite")
        if target.exists() and file_sha(target) != sha:
            raise MigrationError("capture archive conflicts with its recorded digest")
        if not target.exists():
            staged.replace(target)
        order = store / (sha + ".json")
        if not order.exists():
            write_json(order, {"observed": datetime.now(UTC).isoformat(timespec="microseconds")})
    return sha


def archive(workspace, plan, digest):
    if not isinstance(digest, str) or not DIGEST.fullmatch(digest):
        raise MigrationError("invalid capture digest")
    path = (
        workspace / "source.sqlite"
        if digest == plan["source_sha"]
        else workspace / "captures" / (digest + ".sqlite")
    )
    if not path.is_file() or file_sha(path) != digest:
        raise MigrationError("captured source snapshot is missing or changed")
    return path


def delta(plan, before, after):
    result = []
    operations = {}
    for table in plan["tables"].values():
        old = {key: canonical(encode(values)) for key, values in source_rows(before, table)}
        new = dict(source_rows(after, table))
        added = old.keys()
        deleted = sorted(added - new.keys())
        inserted = sorted(new.keys() - added)
        changed = sorted(
            key for key in new.keys() & added if canonical(encode(new[key])) != old[key]
        )
        name = table["name"]
        result.append(
            {"table": name, "insert": len(inserted), "update": len(changed), "delete": len(deleted)}
        )
        operations[name] = {
            "delete": deleted,
            "upsert": [new[key] for key in [*inserted, *changed]],
        }
    return result, operations


def verify(conn, plan, workspace):
    with conn.transaction():
        lock(conn, plan["destination"])
        current = state(conn, plan)
        if not current or current[0] != "ready":
            raise MigrationError("destination has not completed the baseline migration")
        table_locks(conn, plan)
        state(conn, plan)
        return reconcile(conn, plan, archive(workspace, plan, current[2]))


def changes(conn, plan, workspace, digest, *, apply=False, confirm_delete=None):
    with conn.transaction():
        lock(conn, plan["destination"])
        current = state(conn, plan)
        if not current or current[0] != "ready":
            raise MigrationError("destination has not completed the baseline migration")
        stage, progress, old, _ = current
        before, after = archive(workspace, plan, old), archive(workspace, plan, digest)
        table_locks(conn, plan)
        state(conn, plan)
        if digest != old:
            observed = (
                plan["created"]
                if digest == plan["source_sha"]
                else read_json(workspace / "captures" / (digest + ".json"))["observed"]
            )
            accepted = (
                read_json(workspace / "captures" / (old + ".json"))["observed"]
                if old != plan["source_sha"]
                else plan["created"]
            )
            if observed <= accepted:
                raise MigrationError("capture predates the accepted snapshot")
        baseline = reconcile(conn, plan, before)
        if not baseline["equal"]:
            raise MigrationError("destination data diverged from the accepted snapshot")
        details, operations = delta(plan, before, after)
        report = {"status": "preview", "previous": old, "capture": digest, "tables": details}
        if not apply:
            return report
        if any(row["delete"] for row in details) and confirm_delete != digest:
            raise MigrationError(
                "deletions require the exact capture digest as explicit confirmation"
            )
        for key in reversed(plan["order"]):
            table = plan["tables"][key]
            remove = operations[key]["delete"]
            if remove:
                predicates = sql.SQL(" AND ").join(
                    sql.SQL("{}=%s").format(ident(col)) for col in columns(table, table["key"])
                )
                command = sql.SQL("DELETE FROM {} WHERE {}").format(
                    ident(plan["destination"], key), predicates
                )
                with conn.cursor() as cursor:
                    cursor.executemany(command, remove)
        for key in plan["order"]:
            put = operations[key]["upsert"]
            if put:
                insert(conn, plan, plan["tables"][key], put, upsert=True)
        verified = reconcile(conn, plan, after)
        if not verified["equal"]:
            raise MigrationError(
                "mapped result differs after captured changes; destination transaction rolled back"
            )
        conn.execute("SET CONSTRAINTS ALL IMMEDIATE")
        save(conn, plan, stage, progress, digest)
        return report | {"status": "applied", "reconciliation": verified}
