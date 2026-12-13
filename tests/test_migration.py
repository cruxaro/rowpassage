import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from decimal import Decimal

import pytest

from rowpassage.change import capture, changes, verify
from rowpassage.demo import MAPPING, seed
from rowpassage.plans import load_plan, plan
from rowpassage.source import MigrationError, file_sha, reader
from rowpassage.target import connect, dry_run, migrate
from rowpassage.web import build_app
from scripts.postgres_fixture import local_cluster


@pytest.fixture(scope="session")
def dsn():
    with local_cluster() as destination:
        yield destination


def prepare(tmp_path, name):
    source = tmp_path / "legacy.sqlite"
    seed(source)
    workspace = tmp_path / "session"
    p = plan(source, workspace, name, MAPPING)
    assert not p["blockers"]
    assert p["profile"]["payments"]["rows"] == 30
    return source, workspace, p


def test_dry_run_resume_crash_and_exact_reconciliation(tmp_path, dsn):
    source, workspace, p = prepare(tmp_path, "rp_recovery")
    before = file_sha(source)
    assert p["order"] == ["clients", "contracts", "payments"]
    with connect(dsn) as conn:
        assert dry_run(conn, p, workspace / "source.sqlite")["equal"]
        assert conn.execute("SELECT to_regnamespace('rp_recovery')").fetchone()[0] is None
        assert (
            migrate(conn, p, workspace / "source.sqlite", page=4, stop_after=1)["status"]
            == "paused"
        )
        assert conn.execute("SELECT COUNT(*) FROM rp_recovery.clients").fetchone()[0] == 4
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os,sys
from pathlib import Path
from rowpassage.plans import load_plan
from rowpassage.target import connect,migrate
workspace=Path(sys.argv[1])
with connect() as conn:
    migrate(conn,load_plan(workspace,execute=True),workspace/"source.sqlite",page=4,hook=lambda:os._exit(76))
""",
            str(workspace),
        ],
        env=os.environ | {"ROWPASSAGE_DSN": dsn},
        check=False,
    )
    assert result.returncode == 76
    with connect(dsn) as conn:
        assert conn.execute("SELECT COUNT(*) FROM rp_recovery.clients").fetchone()[0] == 4
        assert migrate(conn, p, workspace / "source.sqlite", page=4)["status"] == "ready"
        result = verify(conn, p, workspace)
        assert result["equal"]
        assert all(row["source_digest"] == row["destination_digest"] for row in result["tables"])
        value = conn.execute("SELECT balance,note FROM rp_recovery.contracts WHERE id=3").fetchone()
        assert value == (Decimal("1234567890123456789012.123456789012"), "agreement 3")
        assert (
            conn.execute(
                "SELECT COUNT(*) FROM pg_constraint co JOIN pg_namespace n ON n.oid=co.connamespace WHERE n.nspname='rp_recovery' AND co.contype='f' AND co.convalidated"
            ).fetchone()[0]
            == 2
        )
    assert file_sha(source) == before


def test_capture_confirmation_and_schema_drift(tmp_path, dsn):
    source, workspace, p = prepare(tmp_path, "rp_capture")
    with connect(dsn) as conn:
        migrate(conn, p, workspace / "source.sqlite")
        with closing(sqlite3.connect(source)) as local:
            local.execute("INSERT INTO clients VALUES (500,'L-500',1)")
            local.execute("UPDATE contracts SET memo=' new note ' WHERE id=2")
            local.execute("DELETE FROM payments WHERE contract_id=5 AND sequence=1")
            local.commit()
        digest = capture(source, workspace, p)
        preview = changes(conn, p, workspace, digest)
        assert sum(item["delete"] for item in preview["tables"]) == 1
        assert sum(item["insert"] for item in preview["tables"]) == 1
        assert sum(item["update"] for item in preview["tables"]) == 1
        with pytest.raises(MigrationError, match="deletions require"):
            changes(conn, p, workspace, digest, apply=True)
        assert verify(conn, p, workspace)["equal"]
        result = changes(conn, p, workspace, digest, apply=True, confirm_delete=digest)
        assert result["reconciliation"]["equal"]
        assert (
            conn.execute("SELECT note FROM rp_capture.contracts WHERE id=2").fetchone()[0]
            == "new note"
        )
        assert conn.execute("SELECT COUNT(*) FROM rp_capture.payments").fetchone()[0] == 29
        assert changes(conn, p, workspace, digest)["previous"] == digest
        conn.execute("ALTER TABLE rp_capture.clients ADD COLUMN extra text")
        with pytest.raises(MigrationError, match="destination schema drift"):
            verify(conn, p, workspace)
    with closing(sqlite3.connect(source)) as local:
        local.execute("ALTER TABLE clients ADD COLUMN later TEXT")
        local.commit()
    with pytest.raises(MigrationError, match="source schema drift"):
        capture(source, workspace, p)


def test_reconciliation_exposes_row_drift(tmp_path, dsn):
    source, workspace, p = prepare(tmp_path, "rp_divergence")
    with connect(dsn) as conn:
        migrate(conn, p, workspace / "source.sqlite")
        conn.execute("UPDATE rp_divergence.contracts SET note='mutated' WHERE id=4")
        evidence = verify(conn, p, workspace)
        assert not evidence["equal"]
        row = next(item for item in evidence["tables"] if item["table"] == "contracts")
        assert row["changed"] == 1 and row["samples"]["changed"] == ["[4]"]
        digest = capture(source, workspace, p)
        with pytest.raises(MigrationError, match="diverged"):
            changes(conn, p, workspace, digest, apply=True)


def test_readonly_profile_and_unsupported_plan(tmp_path):
    source = tmp_path / "legacy.sqlite"
    seed(source)
    with reader(source) as conn, pytest.raises(sqlite3.OperationalError):
        conn.execute("DELETE FROM clients")
    with closing(sqlite3.connect(source)) as conn:
        conn.execute("UPDATE contracts SET balance='not monetary' WHERE id=1")
        conn.commit()
    first = plan(source, tmp_path / "blocked", "rp_invalid", MAPPING)
    assert first["profile"]["contracts"]["rejected"] == 1
    with pytest.raises(MigrationError, match="blockers"):
        load_plan(tmp_path / "blocked", execute=True)
    with closing(sqlite3.connect(source)) as conn:
        conn.execute("CREATE TABLE old_log (message TEXT CHECK(length(message)<20))")
        conn.commit()
    second = plan(source, tmp_path / "unsupported", "rp_legacy", MAPPING)
    assert any("unsupported table semantics" in row for row in second["blockers"])
    assert any("no declared stable" in row for row in second["blockers"])


def test_web_workspace_host_and_plan_export(tmp_path):
    _, workspace, p = prepare(tmp_path, "rp_viewer")
    app = build_app(workspace, hosts=("localhost",))
    client = app.test_client()
    assert client.get("/plan.json").json["id"] == p["id"]
    assert client.get("/plan.json", base_url="http://attacker.invalid").status_code == 400
    assert client.get("/report/../../plan").status_code == 404
    assert client.post("/plan.json").status_code == 405


def test_cyclic_relationships_are_validated_after_loading(tmp_path, dsn):
    source = tmp_path / "cycle.sqlite"
    with closing(sqlite3.connect(source)) as conn:
        conn.executescript("""
            CREATE TABLE alpha(id INTEGER PRIMARY KEY, b INTEGER NOT NULL REFERENCES beta(id));
            CREATE TABLE beta(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES alpha(id));
            INSERT INTO alpha VALUES(1,1);
            INSERT INTO beta VALUES(1,1);
        """)
    workspace = tmp_path / "cycle"
    proposal = plan(source, workspace, "rp_cycle", {})
    assert not proposal["blockers"]
    with connect(dsn) as conn:
        assert dry_run(conn, proposal, workspace / "source.sqlite")["equal"]
        assert migrate(conn, proposal, workspace / "source.sqlite")["status"] == "ready"
        assert verify(conn, proposal, workspace)["equal"]
        conn.execute("CREATE SCHEMA rp_unrelated")
        conn.execute(
            "CREATE TABLE rp_unrelated.watched(id bigint REFERENCES rp_cycle.alpha(id) ON DELETE CASCADE)"
        )
        with pytest.raises(MigrationError, match="destination schema drift"):
            verify(conn, proposal, workspace)


def test_bad_plan_keeps_the_original_diagnostic_when_receipt_cannot_be_written(tmp_path, capsys):
    from rowpassage.cli import main

    (tmp_path / "plan.json").write_text("{}", encoding="utf-8")
    (tmp_path / "error.json").mkdir()
    assert main(["verify", str(tmp_path)]) == 1
    error = capsys.readouterr().err
    assert "plan metadata failed its digest check" in error
    assert "Could not save error.json" in error
    assert (tmp_path / "error.json").is_dir()


def test_non_object_plan_reports_failed_digest(tmp_path):
    (tmp_path / "plan.json").write_text("[]", encoding="utf-8")
    with pytest.raises(MigrationError, match="plan metadata failed its digest check"):
        load_plan(tmp_path)
