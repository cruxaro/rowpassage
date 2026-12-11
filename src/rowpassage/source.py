import hashlib
import json
import math
import re
import sqlite3
import time
from collections import Counter
from contextlib import closing, contextmanager
from datetime import date
from decimal import Decimal
from pathlib import Path

NAME = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,46}")
MAX_SNAPSHOT = 48 * 1024**2
MAX_ROWS = 70_000
MAX_CELL = 64 * 1024
TYPES = {
    "INTEGER": "bigint",
    "INT": "bigint",
    "BIGINT": "bigint",
    "SMALLINT": "bigint",
    "TEXT": "text",
    "CHAR": "text",
    "VARCHAR": "text",
    "REAL": "double precision",
    "DOUBLE": "double precision",
    "FLOAT": "double precision",
    "BLOB": "bytea",
    "BOOLEAN": "boolean",
    "DATE": "date",
    "NUMERIC": "numeric",
    "DECIMAL": "numeric",
}
TRANSFORMS = {"identity", "trim", "empty_null", "parse_integer", "parse_date", "parse_decimal"}
RULE = re.compile(
    r"\b(CHECK|COLLATE|GENERATED|AUTOINCREMENT|DEFERRABLE|MATCH)\b|ON\s+CONFLICT", re.I
)
ACTIONS = {"NO ACTION", "RESTRICT", "CASCADE", "SET NULL"}


class MigrationError(ValueError):
    pass


def label(value):
    if (
        not isinstance(value, str)
        or not NAME.fullmatch(value)
        or value.casefold().startswith(("sqlite_", "rowpassage_"))
    ):
        raise MigrationError("unsupported SQL identifier")
    return value


def q(name):
    return '"' + label(name) + '"'


def canonical(value):
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def fingerprint(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def file_sha(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


@contextmanager
def reader(path):
    with closing(
        sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=3)
    ) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA trusted_schema=OFF")
        conn.execute("PRAGMA query_only=ON")
        yield conn


def snapshot(live, destination):
    if destination.exists():
        raise MigrationError("snapshot destination already exists")
    if live.stat().st_size > MAX_SNAPSHOT:
        raise MigrationError("source file exceeds the local snapshot limit")
    deadline = time.monotonic() + 12

    def progress(_status, _remaining, total):
        if time.monotonic() > deadline or total * 8192 > MAX_SNAPSHOT * 2:
            raise MigrationError("source backup exceeded its bounded size or deadline")

    with reader(live) as source, closing(sqlite3.connect(destination)) as output:
        source.backup(output, pages=64, progress=progress, sleep=0.02)
    if destination.stat().st_size > MAX_SNAPSHOT:
        raise MigrationError("snapshot exceeds the local byte limit")
    return file_sha(destination)


def schema(conn):
    objects = conn.execute("""SELECT type,name,tbl_name,sql FROM sqlite_schema
        WHERE substr(lower(name),1,7) <> 'sqlite_' ORDER BY type,name""").fetchall()
    errors, tables = [], {}
    raw = []
    for obj in objects:
        kind, name, _, definition = tuple(obj)
        raw.append(tuple(obj))
        if kind in ("view", "trigger"):
            errors.append(f"{kind} {name} needs a separate behavioral migration")
        if kind != "table":
            continue
        try:
            label(name)
        except MigrationError:
            errors.append(f"table identifier is unsupported: {name!r}")
            continue
        if RULE.search(definition or "") or re.match(r"CREATE\s+VIRTUAL", definition or "", re.I):
            errors.append(f"{name} contains unsupported table semantics")
        columns = []
        for row in conn.execute("SELECT * FROM pragma_table_xinfo(?)", (name,)):
            col = row["name"]
            declared = (row["type"] or "").upper().strip()
            base = re.sub(r"\s*\([^)]*\)\s*$", "", declared)
            try:
                label(col)
            except MigrationError:
                errors.append(f"column identifier is unsupported: {name}.{col!r}")
            if row["hidden"] or row["dflt_value"] is not None:
                errors.append(
                    f"{name}.{col} has a generated field or a default requiring a separate mapping"
                )
            columns.append(
                {
                    "source": col,
                    "name": col,
                    "declared": declared,
                    "type": TYPES.get(base),
                    "transform": "identity",
                    "required": bool(row["notnull"] or row["pk"]),
                    "pk": row["pk"],
                }
            )
        names = {col["source"] for col in columns}
        keys = [item["source"] for item in sorted(columns, key=lambda col: col["pk"]) if item["pk"]]
        if not keys:
            errors.append(f"{name} has no declared stable primary key")
        if len(columns) > 45 or len(keys) > 6:
            errors.append(f"{name} exceeds the column or primary-key limit")
        indexes = []
        for idx in conn.execute("SELECT * FROM pragma_index_list(?)", (name,)):
            if idx["origin"] == "pk":
                continue
            idx_cols = [
                x
                for x in conn.execute("SELECT * FROM pragma_index_xinfo(?)", (idx["name"],))
                if x["key"]
            ]
            if (
                idx["partial"]
                or not idx_cols
                or any(
                    x["name"] not in names or x["coll"] != "BINARY" or x["desc"] for x in idx_cols
                )
            ):
                errors.append(f"index {idx['name']} needs a separate mapping")
            else:
                indexes.append(
                    {"columns": [x["name"] for x in idx_cols], "unique": bool(idx["unique"])}
                )
        groups = {}
        for link in conn.execute(
            "SELECT * FROM pragma_foreign_key_list(?) ORDER BY id,seq", (name,)
        ):
            fk = groups.setdefault(
                link["id"],
                {
                    "target": link["table"],
                    "from": [],
                    "to": [],
                    "on_update": link["on_update"],
                    "on_delete": link["on_delete"],
                },
            )
            fk["from"].append(link["from"])
            fk["to"].append(link["to"])
            if link["on_update"] not in ACTIONS or link["on_delete"] not in ACTIONS:
                errors.append(f"{name} foreign key action requires manual mapping")
        tables[name] = {
            "name": name,
            "columns": columns,
            "key": keys,
            "indexes": indexes,
            "foreign_keys": list(groups.values()),
        }
    if not 1 <= len(tables) <= 28:
        errors.append("support requires between 1 and 28 ordinary tables")
    for table in tables.values():
        for link in table["foreign_keys"]:
            if link["target"] not in tables:
                errors.append(f"{table['name']} references an unavailable table")
                continue
            parent = tables[link["target"]]
            if all(col is None for col in link["to"]):
                link["to"] = parent["key"]
            uniques = [parent["key"]] + [
                index["columns"] for index in parent["indexes"] if index["unique"]
            ]
            if link["to"] not in uniques:
                errors.append(
                    f"{table['name']} foreign key does not reference a supported unique key"
                )
    pk_collision = len({name.casefold() for name in tables}) != len(tables)
    if pk_collision:
        errors.append("table names collide case-insensitively")
    return {"fingerprint": fingerprint(raw), "tables": tables, "blockers": sorted(set(errors))}


def apply_mapping(spec, mapping):
    if not isinstance(mapping, dict) or set(mapping) - spec["tables"].keys():
        raise MigrationError("mapping contains an unknown table")
    for table in spec["tables"].values():
        changes = mapping.get(table["name"], {})
        if not isinstance(changes, dict) or set(changes) - {
            col["source"] for col in table["columns"]
        }:
            raise MigrationError("mapping contains an unknown column")
        for col in table["columns"]:
            opts = changes.get(col["source"], {})
            if not isinstance(opts, dict) or set(opts) - {"type", "transform", "rename"}:
                raise MigrationError("invalid type mapping definition")
            if opts.get("type", col["type"]) not in {*TYPES.values(), None}:
                raise MigrationError("destination type is outside the supported profile")
            col["type"] = opts.get("type", col["type"])
            col["transform"] = opts.get("transform", "identity")
            if col["transform"] not in TRANSFORMS:
                raise MigrationError("unknown transformation")
            col["name"] = label(opts["rename"]) if "rename" in opts else col["name"]
            if col["type"] is None:
                spec["blockers"].append(
                    f"{table['name']}.{col['source']} requires an explicit destination type"
                )
            if col["pk"] and (
                col["type"] not in ("bigint", "text") or col["transform"] != "identity"
            ):
                spec["blockers"].append(
                    f"{table['name']} primary key needs an unchanged text or integer mapping"
                )
        if len({x["name"].casefold() for x in table["columns"]}) != len(table["columns"]):
            raise MigrationError("destination column names collide")
    for table in spec["tables"].values():
        source = {item["source"]: item for item in table["columns"]}
        for key in table["foreign_keys"]:
            if key["target"] not in spec["tables"]:
                continue
            parent = {item["source"]: item for item in spec["tables"][key["target"]]["columns"]}
            if len(key["from"]) != len(key["to"]) or any(
                a not in source
                or b not in parent
                or source[a]["type"] != parent[b]["type"]
                or source[a]["transform"] != "identity"
                or parent[b]["transform"] != "identity"
                for a, b in zip(key["from"], key["to"], strict=False)
            ):
                spec["blockers"].append(
                    f"{table['name']} relationship needs a type-aligned untransformed key"
                )
    return spec


def order_tables(tables):
    remaining = set(tables)
    ordered = []
    while remaining:
        ready = sorted(
            name
            for name in remaining
            if not {fk["target"] for fk in tables[name]["foreign_keys"] if fk["target"] != name}
            & remaining
        )
        if not ready:
            # FKs are installed after all table loads. Cycles need no data-order shortcut.
            ready = [min(remaining)]
        for name in ready:
            ordered.append(name)
            remaining.remove(name)
    return ordered


def transform(col, value):
    method, target = col["transform"], col["type"]
    if value is not None:
        if method == "trim":
            if not isinstance(value, str) or target != "text":
                raise MigrationError("trim requires a text value and text destination")
            value = value.strip()
        elif method == "empty_null" and isinstance(value, str) and not value.strip():
            value = None
        elif method == "parse_integer":
            if isinstance(value, str) and re.fullmatch(r"-?\d{1,19}", value):
                value = int(value)
            elif type(value) is not int:
                raise MigrationError("value is not an exact integer")
        elif method == "parse_date" and not isinstance(value, str):
            raise MigrationError("date transformation requires an ISO string")
        elif method == "parse_decimal":
            if isinstance(value, str) and re.fullmatch(r"-?\d{1,22}(?:\.\d{1,12})?", value):
                value = Decimal(value)
            elif type(value) is not int:
                raise MigrationError("decimal transformation requires exact text or integer input")
    if value is None:
        if col["required"]:
            raise MigrationError("required value is NULL")
        return None
    if target == "bigint" and type(value) is int and -(2**63) <= value < 2**63:
        return value
    if (
        target == "text"
        and isinstance(value, str)
        and "\x00" not in value
        and len(value.encode()) <= MAX_CELL
    ):
        return value
    if target == "bytea" and isinstance(value, bytes) and len(value) <= MAX_CELL:
        return value
    if target == "boolean" and type(value) is int and value in (0, 1):
        return bool(value)
    if target == "numeric" and (type(value) is int or isinstance(value, Decimal)):
        return Decimal(value)
    if (
        target == "double precision"
        and type(value) in (int, float)
        and math.isfinite(value)
        and (type(value) is float or abs(value) <= 2**53)
    ):
        return float(value)
    if target == "date" and isinstance(value, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    raise MigrationError(f"incompatible storage value for {target or 'unmapped type'}")


def rows(conn, table, after=None, limit=150):
    names = [x["source"] for x in table["columns"]]
    columns = ",".join(map(q, names))
    keys = ",".join(map(q, table["key"]))
    predicate = "" if after is None else f"WHERE ({keys}) > ({','.join('?' for _ in after)})"
    args = () if after is None else tuple(after)
    return conn.execute(
        f"SELECT {columns} FROM {q(table['name'])} {predicate} ORDER BY {keys} LIMIT ?",
        (*args, limit),
    ).fetchall()


def profile(conn, spec):
    remaining = MAX_ROWS
    observations = {}
    for table in spec["tables"].values():
        cols = table["columns"]
        counts = {col["source"]: Counter() for col in cols}
        errors = []
        rejected = 0
        count = 0
        with closing(
            conn.execute(f"SELECT {','.join(q(x['source']) for x in cols)} FROM {q(table['name'])}")
        ) as cursor:
            for row in cursor:
                count += 1
                remaining -= 1
                if remaining < 0:
                    raise MigrationError(
                        "total source row count exceeds the supported local profile"
                    )
                invalid = []
                for col, value in zip(cols, row, strict=True):
                    counts[col["source"]][type(value).__name__] += 1
                    try:
                        transform(col, value)
                    except MigrationError as exc:
                        invalid.append({"column": col["source"], "reason": str(exc)})
                if invalid:
                    rejected += 1
                    if len(errors) < 20:
                        errors.append({"scan_row": count, "issues": invalid})
        observations[table["name"]] = {
            "rows": count,
            "types": counts,
            "rejected": rejected,
            "examples": errors,
        }
    return observations
