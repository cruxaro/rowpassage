import ipaddress
import os
from contextlib import contextmanager
from datetime import date
from decimal import Decimal

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
from psycopg.types.json import Jsonb

from .source import MAX_ROWS, MigrationError, canonical, fingerprint, reader, rows, transform

META = "rowpassage_state"


@contextmanager
def connect(dsn=None):
    settings = conninfo_to_dict(dsn if dsn is not None else os.environ.get("ROWPASSAGE_DSN", ""))
    allowed = {"host", "port", "user", "dbname", "password", "connect_timeout"}
    if set(settings) - allowed or "dbname" not in settings or "host" not in settings:
        raise MigrationError("provide a local PostgreSQL host and database in ROWPASSAGE_DSN")
    host = settings["host"]
    if not host.startswith("/"):
        try:
            if not ipaddress.ip_address(host).is_loopback:
                raise ValueError
        except ValueError as exc:
            raise MigrationError(
                "destination must use an explicit numeric loopback or Unix socket"
            ) from exc
    settings["connect_timeout"] = "4"
    with psycopg.connect(**settings, autocommit=True, application_name="rowpassage") as conn:
        yield conn


def ident(*parts):
    return sql.Identifier(*parts)


def names(seq):
    return sql.SQL(", ").join(map(ident, seq))


def columns(table, source_names=None):
    by_source = {col["source"]: col["name"] for col in table["columns"]}
    return (
        [by_source[name] for name in source_names]
        if source_names is not None
        else [col["name"] for col in table["columns"]]
    )


def lock(conn, dest):
    conn.execute("SET LOCAL search_path TO pg_catalog")
    conn.execute("SET LOCAL lock_timeout = '4s'")
    conn.execute("SET LOCAL statement_timeout = '20s'")
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (dest,))


def structure(conn, dest):
    cols = conn.execute(
        """SELECT c.relname, a.attname,format_type(a.atttypid,a.atttypmod),
                         a.attnotnull,a.attidentity,a.attgenerated,
                         pg_get_expr(ad.adbin,ad.adrelid), COALESCE(coll.collname,'')
                    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                    JOIN pg_attribute a ON a.attrelid=c.oid
                    LEFT JOIN pg_attrdef ad ON ad.adrelid=c.oid AND ad.adnum=a.attnum
                    LEFT JOIN pg_collation coll ON coll.oid=a.attcollation
                    WHERE n.nspname=%s AND c.relkind IN ('r','p') AND c.relname<>%s
                    AND a.attnum>0 AND NOT a.attisdropped ORDER BY c.relname,a.attnum""",
        (dest, META),
    ).fetchall()
    constraints = conn.execute(
        """SELECT c.relname,co.conname,co.contype,co.convalidated,pg_get_constraintdef(co.oid)
                    FROM pg_constraint co JOIN pg_class c ON c.oid=co.conrelid
                    JOIN pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname=%s AND c.relname<>%s ORDER BY c.relname,co.conname""",
        (dest, META),
    ).fetchall()
    indexes = conn.execute(
        """SELECT tablename,indexname,indexdef FROM pg_indexes
                    WHERE schemaname=%s AND tablename<>%s ORDER BY tablename,indexname""",
        (dest, META),
    ).fetchall()
    triggers = conn.execute(
        """SELECT c.relname,tg.tgname,pg_get_triggerdef(tg.oid)
                    FROM pg_trigger tg JOIN pg_class c ON c.oid=tg.tgrelid
                    JOIN pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname=%s AND NOT tg.tgisinternal ORDER BY c.relname,tg.tgname""",
        (dest,),
    ).fetchall()
    incoming = conn.execute(
        """SELECT un.nspname,u.relname,co.conname,pg_get_constraintdef(co.oid)
           FROM pg_constraint co JOIN pg_class t ON t.oid=co.confrelid
           JOIN pg_namespace tn ON tn.oid=t.relnamespace
           JOIN pg_class u ON u.oid=co.conrelid JOIN pg_namespace un ON un.oid=u.relnamespace
           WHERE co.contype='f' AND tn.nspname=%s AND un.nspname<>%s
           ORDER BY un.nspname,u.relname,co.conname""",
        (dest, dest),
    ).fetchall()
    return fingerprint([cols, constraints, indexes, triggers, incoming])


def create(conn, plan):
    dest = plan["destination"]
    conn.execute(sql.SQL("CREATE SCHEMA {}").format(ident(dest)))
    for table in plan["tables"].values():
        definitions = []
        for col in table["columns"]:
            collate = sql.SQL(' COLLATE pg_catalog."C"') if col["type"] == "text" else sql.SQL("")
            definitions.append(
                sql.SQL("{} {}{}{}").format(
                    ident(col["name"]),
                    sql.SQL(col["type"]),
                    collate,
                    sql.SQL(" NOT NULL" if col["required"] else ""),
                )
            )
        definitions.append(sql.SQL("PRIMARY KEY ({})").format(names(columns(table, table["key"]))))
        for index in table["indexes"]:
            if index["unique"]:
                definitions.append(
                    sql.SQL("UNIQUE ({})").format(names(columns(table, index["columns"])))
                )
        conn.execute(
            sql.SQL("CREATE TABLE {} ({})").format(
                ident(dest, table["name"]), sql.SQL(", ").join(definitions)
            )
        )
    conn.execute(
        sql.SQL("""CREATE TABLE {}(id text PRIMARY KEY, stage text NOT NULL,
                             progress jsonb NOT NULL, snapshot text NOT NULL, signature text NOT NULL)""").format(
            ident(dest, META)
        )
    )
    conn.execute(
        sql.SQL("INSERT INTO {} VALUES (%s,'copying',%s,%s,%s)").format(ident(dest, META)),
        (plan["id"], Jsonb({}), plan["source_sha"], structure(conn, dest)),
    )


def state(conn, plan):
    dest = plan["destination"]
    exists = conn.execute(
        "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=%s)", (dest,)
    ).fetchone()[0]
    if not exists:
        return None
    if conn.execute("SELECT to_regclass(%s)", (f'"{dest}"."{META}"',)).fetchone()[0] is None:
        raise MigrationError("destination schema already exists and is outside this run")
    row = conn.execute(
        sql.SQL("SELECT stage,progress,snapshot,signature FROM {} WHERE id=%s FOR UPDATE").format(
            ident(dest, META)
        ),
        (plan["id"],),
    ).fetchone()
    if row is None:
        raise MigrationError("destination belongs to another plan")
    if structure(conn, dest) != row[3]:
        raise MigrationError("destination schema drift detected")
    return row


def save(conn, plan, stage, progress, snapshot_id):
    dest = plan["destination"]
    conn.execute(
        sql.SQL(
            "UPDATE {} SET stage=%s, progress=%s, snapshot=%s, signature=%s WHERE id=%s"
        ).format(ident(dest, META)),
        (stage, Jsonb(progress), snapshot_id, structure(conn, dest), plan["id"]),
    )


def constraints(conn, plan):
    dest = plan["destination"]
    for table in plan["tables"].values():
        for index, fk in enumerate(table["foreign_keys"], 1):
            parent = plan["tables"][fk["target"]]
            conn.execute(
                sql.SQL("""ALTER TABLE {} ADD CONSTRAINT {} FOREIGN KEY ({})
                          REFERENCES {} ({}) ON UPDATE {} ON DELETE {} DEFERRABLE INITIALLY DEFERRED""").format(
                    ident(dest, table["name"]),
                    ident(f"rp_ref_{index}"),
                    names(columns(table, fk["from"])),
                    ident(dest, parent["name"]),
                    names(columns(parent, fk["to"])),
                    sql.SQL(fk["on_update"]),
                    sql.SQL(fk["on_delete"]),
                )
            )
        for index, obj in enumerate(table["indexes"], 1):
            if not obj["unique"]:
                identifier = f"rp_{table['name'][:28]}_{index}_{fingerprint(table['name'])[:8]}"
                conn.execute(
                    sql.SQL("CREATE INDEX {} ON {} ({})").format(
                        ident(identifier),
                        ident(dest, table["name"]),
                        names(columns(table, obj["columns"])),
                    )
                )


def get_key(table, values):
    positions = {col["source"]: i for i, col in enumerate(table["columns"])}
    return tuple(values[positions[col]] for col in table["key"])


def typed(table, row):
    return tuple(transform(col, val) for col, val in zip(table["columns"], row, strict=True))


def insert(conn, plan, table, batch, *, upsert=False):
    col_names = columns(table)
    command = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        ident(plan["destination"], table["name"]),
        names(col_names),
        sql.SQL(",").join(sql.Placeholder() * len(col_names)),
    )
    if upsert:
        keys = columns(table, table["key"])
        changed = [name for name in col_names if name not in keys]
        if changed:
            command += sql.SQL(" ON CONFLICT ({}) DO UPDATE SET {}").format(
                names(keys),
                sql.SQL(",").join(
                    sql.SQL("{} = EXCLUDED.{}").format(ident(name), ident(name)) for name in changed
                ),
            )
        else:
            command += sql.SQL(" ON CONFLICT ({}) DO NOTHING").format(names(keys))
    with conn.cursor() as cursor:
        cursor.executemany(command, batch)


def encode(row):
    def val(value):
        if isinstance(value, bytes):
            return ["bytes", value.hex()]
        if isinstance(value, Decimal):
            digits = format(value, "f")
            return ["decimal", digits.rstrip("0").rstrip(".") if "." in digits else digits]
        if isinstance(value, float):
            return ["float", (0.0 if value == 0 else value).hex()]
        if isinstance(value, date):
            return ["date", value.isoformat()]
        return value

    return [val(value) for value in row]


def source_rows(path, table):
    with reader(path) as conn:
        after = None
        seen = 0
        while raw := rows(conn, table, after, 350):
            for item in raw:
                seen += 1
                if seen > MAX_ROWS:
                    raise MigrationError("capture exceeds the supported row limit")
                values = typed(table, item)
                yield get_key(table, values), values
            after = get_key(table, raw[-1])


def target_rows(conn, plan, table):
    with conn.cursor(name="rowpassage_rows") as cursor:
        cursor.itersize = 350
        cursor.execute(
            sql.SQL("SELECT {} FROM {}").format(
                names(columns(table)), ident(plan["destination"], table["name"])
            )
        )
        for number, values in enumerate(cursor, 1):
            if number > MAX_ROWS:
                raise MigrationError("destination reconciliation exceeds the supported row limit")
            yield get_key(table, values), values


def reconcile(conn, plan, path):
    detail = []
    for name, table in plan["tables"].items():
        expected = {
            canonical(key): fingerprint(encode(values)) for key, values in source_rows(path, table)
        }
        actual = {
            canonical(key): fingerprint(encode(values))
            for key, values in target_rows(conn, plan, table)
        }
        missing = expected.keys() - actual.keys()
        extra = actual.keys() - expected.keys()
        divergent = {key for key in expected.keys() & actual.keys() if expected[key] != actual[key]}
        detail.append(
            {
                "table": name,
                "source": len(expected),
                "destination": len(actual),
                "missing": len(missing),
                "extra": len(extra),
                "changed": len(divergent),
                "samples": {
                    "missing": sorted(missing)[:12],
                    "extra": sorted(extra)[:12],
                    "changed": sorted(divergent)[:12],
                },
                "source_digest": fingerprint(sorted(expected.items())),
                "destination_digest": fingerprint(sorted(actual.items())),
            }
        )
    return {
        "equal": all(row["missing"] == row["extra"] == row["changed"] == 0 for row in detail),
        "tables": detail,
    }


def table_locks(conn, plan):
    for name in sorted(plan["tables"]):
        conn.execute(
            sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(
                ident(plan["destination"], name)
            )
        )


def migrate(conn, plan, path, *, page=150, stop_after=None, hook=None):
    batches = 0
    while True:
        with conn.transaction():
            lock(conn, plan["destination"])
            checkpoint = state(conn, plan)
            if checkpoint is None:
                create(conn, plan)
                checkpoint = state(conn, plan)
            table_locks(conn, plan)
            stage, progress, snapshot_id, _ = state(conn, plan)
            if stage == "ready":
                if snapshot_id != plan["source_sha"]:
                    raise MigrationError(
                        "destination has already advanced to a captured source snapshot"
                    )
                return {"status": "ready", "batches": batches}
            next_table = next(
                (name for name in plan["order"] if not progress.get(name, {}).get("complete")), None
            )
            if next_table is None:
                constraints(conn, plan)
                evidence = reconcile(conn, plan, path)
                if not evidence["equal"]:
                    raise MigrationError("destination rows differ from the mapped source")
                save(conn, plan, "ready", progress, plan["source_sha"])
                return {"status": "ready", "batches": batches, "reconciliation": evidence}
            table = plan["tables"][next_table]
            checkpoint = progress.get(next_table, {"last": None, "rows": 0, "complete": False})
            with reader(path) as source:
                batch = rows(source, table, checkpoint["last"], page)
            if batch:
                insert(conn, plan, table, [typed(table, row) for row in batch])
                checkpoint["last"] = list(get_key(table, batch[-1]))
                checkpoint["rows"] += len(batch)
                if hook:
                    hook()
                batches += 1
            checkpoint["complete"] = len(batch) < page
            progress[next_table] = checkpoint
            save(conn, plan, "copying", progress, plan["source_sha"])
        if stop_after is not None and batches >= stop_after:
            return {"status": "paused", "batches": batches}


def dry_run(conn, plan, path):
    with conn.transaction(force_rollback=True):
        lock(conn, plan["destination"])
        if state(conn, plan) is not None:
            raise MigrationError("dry run requires an unused destination schema")
        create(conn, plan)
        for name in plan["order"]:
            table = plan["tables"][name]
            batch = []
            for _, values in source_rows(path, table):
                batch.append(values)
                if len(batch) == 150:
                    insert(conn, plan, table, batch)
                    batch = []
            if batch:
                insert(conn, plan, table, batch)
        constraints(conn, plan)
        return reconcile(conn, plan, path)
