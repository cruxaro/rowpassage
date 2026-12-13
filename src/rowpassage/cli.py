import argparse
import sqlite3
import sys
import time
from pathlib import Path

import psycopg
from waitress import serve

from .change import capture, changes, verify
from .demo import MAPPING, seed
from .plans import confirm, load_plan, plan, read_json, write_json
from .source import MigrationError, canonical, reader, schema
from .target import connect, dry_run, migrate
from .web import build_app


def save_proof(root, command, result):
    history = root / "evidence"
    history.mkdir(mode=0o700, exist_ok=True)
    proof = history / f"{time.time_ns()}-{command}.json"
    write_json(proof, result)
    write_json(root / (command + ".json"), result)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="rowpassage")
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo")
    demo.add_argument("source", type=Path)
    demo.add_argument("--mapping", type=Path)
    inspect = sub.add_parser("inspect")
    inspect.add_argument("source", type=Path)
    planner = sub.add_parser("plan")
    planner.add_argument("source", type=Path)
    planner.add_argument("workspace", type=Path)
    planner.add_argument("--schema", required=True)
    planner.add_argument("--mapping", type=Path)
    dry = sub.add_parser("dry-run")
    dry.add_argument("workspace", type=Path)
    apply = sub.add_parser("apply")
    apply.add_argument("workspace", type=Path)
    apply.add_argument("--confirm", required=True)
    apply.add_argument("--page", type=int, default=150)
    apply.add_argument("--stop-after", type=int)
    compare = sub.add_parser("verify")
    compare.add_argument("workspace", type=Path)
    source = sub.add_parser("capture")
    source.add_argument("workspace", type=Path)
    source.add_argument("source", type=Path)
    preview = sub.add_parser("preview")
    preview.add_argument("workspace", type=Path)
    preview.add_argument("capture")
    sync = sub.add_parser("sync")
    sync.add_argument("workspace", type=Path)
    sync.add_argument("capture")
    sync.add_argument("--confirm", required=True)
    sync.add_argument("--confirm-delete")
    serve_cmd = sub.add_parser("serve")
    serve_cmd.add_argument("workspace", type=Path)
    serve_cmd.add_argument("--port", type=int, default=8042)
    args = parser.parse_args(argv)
    command = args.command
    try:
        if command == "demo":
            seed(args.source)
            if args.mapping:
                with args.mapping.open("x") as stream:
                    stream.write(canonical(MAPPING) + "\n")
            return 0
        if command == "inspect":
            with reader(args.source) as cx:
                print(canonical(schema(cx)))
            return 0
        root = args.workspace.resolve()
        if command == "plan":
            mapping = read_json(args.mapping) if args.mapping else {}
            result = plan(args.source, root, args.schema, mapping)
            print(canonical(result))
            return 2 if result["blockers"] else 0
        if command == "serve":
            load_plan(root)
            if not 1024 <= args.port <= 65535:
                raise MigrationError("port outside supported range")
            serve(
                build_app(root),
                host="127.0.0.1",
                port=args.port,
                threads=2,
                connection_limit=24,
                max_request_header_size=16_384,
                max_request_body_size=1024,
                channel_timeout=20,
            )
            return 0
        contract = load_plan(root, execute=True)
        if command == "capture":
            result = {"capture": capture(args.source, root, contract)}
        else:
            with connect() as conn:
                if command == "dry-run":
                    result = dry_run(conn, contract, root / "source.sqlite")
                elif command == "apply":
                    confirm(contract, args.confirm)
                    if not 1 <= args.page <= 750 or (
                        args.stop_after is not None and args.stop_after < 1
                    ):
                        raise MigrationError(
                            "use between 1 and 750 rows per batch and a positive stop count"
                        )
                    result = migrate(
                        conn,
                        contract,
                        root / "source.sqlite",
                        page=args.page,
                        stop_after=args.stop_after,
                    )
                elif command == "verify":
                    result = verify(conn, contract, root)
                elif command == "preview":
                    result = changes(conn, contract, root, args.capture)
                else:
                    confirm(contract, args.confirm)
                    result = changes(
                        conn,
                        contract,
                        root,
                        args.capture,
                        apply=True,
                        confirm_delete=args.confirm_delete,
                    )
        save_proof(root, command, result)
        print(canonical(result))
        return 0 if result.get("equal", True) else 2
    except (MigrationError, psycopg.Error, sqlite3.Error, OSError, ValueError) as exc:
        if isinstance(exc, psycopg.Error):
            message = f"PostgreSQL operation failed ({exc.sqlstate or 'connection'})."
            if exc.diag.constraint_name:
                message += f" Constraint {exc.diag.constraint_name}."
        elif isinstance(exc, sqlite3.Error):
            message = f"SQLite operation failed ({exc.sqlite_errorname or type(exc).__name__})."
        else:
            message = str(exc)
        print(message, file=sys.stderr)
        workspace = getattr(args, "workspace", None)
        if workspace and (workspace / "plan.json").is_file():
            try:
                write_json(
                    workspace.resolve() / "error.json", {"operation": command, "reason": message}
                )
            except OSError:
                print("Could not save error.json in the workspace.", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
