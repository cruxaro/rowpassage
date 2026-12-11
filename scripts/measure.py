import json
import platform
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from rowpassage.change import capture, changes, verify
from rowpassage.demo import MAPPING, seed
from rowpassage.plans import plan
from rowpassage.target import connect, dry_run, migrate
from scripts.postgres_fixture import local_cluster


def main():
    samples = []
    with (
        TemporaryDirectory(prefix="rowpassage-measure-") as folder,
        local_cluster() as dsn,
        connect(dsn) as conn,
    ):
        root = Path(folder)
        source = root / "legacy.sqlite"
        seed(source, 3000)
        started = perf_counter()
        p = plan(source, root / "work", "rp_measure", MAPPING)
        samples.append({"operation": "plan", "seconds": perf_counter() - started})
        loc = root / "work/source.sqlite"
        started = perf_counter()
        assert dry_run(conn, p, loc)["equal"]
        samples.append({"operation": "dry_run", "seconds": perf_counter() - started})
        started = perf_counter()
        result = migrate(conn, p, loc, page=350)
        assert result["status"] == "ready"
        samples.append(
            {
                "operation": "migration",
                "seconds": perf_counter() - started,
                "batches": result["batches"],
            }
        )
        started = perf_counter()
        assert verify(conn, p, root / "work")["equal"]
        samples.append({"operation": "reconcile", "seconds": perf_counter() - started})
        with closing(sqlite3.connect(source)) as live:
            live.execute("UPDATE contracts SET memo=' delta ' WHERE id<=120")
            live.commit()
        started = perf_counter()
        next_sha = capture(source, root / "work", p)
        proof = changes(conn, p, root / "work", next_sha, apply=True)
        assert proof["reconciliation"]["equal"]
        assert sum(row["update"] for row in proof["tables"]) == 120
        samples.append(
            {
                "operation": "capture_apply_reconcile",
                "seconds": perf_counter() - started,
                "updates": 120,
            }
        )
        database = conn.execute("SHOW server_version").fetchone()[0]
    print(
        json.dumps(
            {
                "system": platform.platform(),
                "python": platform.python_version(),
                "sqlite": sqlite3.sqlite_version,
                "postgres": database,
                "mapped_rows": 12000,
                "samples": samples,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
