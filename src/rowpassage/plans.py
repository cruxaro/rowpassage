import json
import os
from datetime import UTC, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

from .source import (
    MigrationError,
    apply_mapping,
    canonical,
    file_sha,
    fingerprint,
    label,
    order_tables,
    profile,
    reader,
    schema,
    snapshot,
)


def write_json(path, data):
    with NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf8", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(canonical(data) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def read_json(path, limit=3_000_000):
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise MigrationError("JSON request exceeds its size limit")
    return json.loads(raw)


def plan(live, workspace, destination, mapping):
    label(destination)
    if not destination.startswith("rp_"):
        raise MigrationError("choose a new destination schema beginning with rp_")
    workspace.mkdir(mode=0o700, parents=True)
    source = workspace / "source.sqlite"
    digest = snapshot(live, source)
    with reader(source) as conn:
        inspected = apply_mapping(schema(conn), mapping)
        if not inspected["blockers"]:
            if conn.execute("PRAGMA foreign_key_check").fetchone() is not None:
                inspected["blockers"].append("source contains existing foreign-key violations")
        observations = profile(conn, inspected) if not inspected["blockers"] else {}
    body = {
        "format": 1,
        "created": datetime.now(UTC).isoformat(timespec="seconds"),
        "destination": destination,
        "source_sha": digest,
        "source_schema": inspected["fingerprint"],
        "mapping": mapping,
        "tables": inspected["tables"],
        "order": order_tables(inspected["tables"]),
        "blockers": sorted(set(inspected["blockers"])),
        "profile": observations,
    }
    for name, data in observations.items():
        if data["rejected"]:
            body["blockers"].append(
                f"{name} contains {data['rejected']} rows rejected by the mapping"
            )
    result = body | {"id": fingerprint(body)}
    write_json(workspace / "plan.json", result)
    return result


def load_plan(workspace, *, execute=False):
    plan = read_json(workspace / "plan.json")
    if (
        not isinstance(plan, dict)
        or plan.get("format") != 1
        or plan.get("id") != fingerprint({k: v for k, v in plan.items() if k != "id"})
    ):
        raise MigrationError("plan metadata failed its digest check")
    if not execute:
        return plan
    if plan["blockers"]:
        raise MigrationError("this plan contains blockers; review plan.json and prepare a new plan")
    source = workspace / "source.sqlite"
    if file_sha(source) != plan["source_sha"]:
        raise MigrationError("frozen source snapshot changed after planning")
    with reader(source) as conn:
        actual = apply_mapping(schema(conn), plan["mapping"])
        if (
            actual["blockers"]
            or actual["fingerprint"] != plan["source_schema"]
            or actual["tables"] != plan["tables"]
        ):
            raise MigrationError("plan no longer matches its frozen source or mapping")
    return plan


def confirm(plan, digest):
    if plan["id"] != digest:
        raise MigrationError("use the exact inspected plan digest as confirmation")
