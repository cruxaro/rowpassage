import json
import signal
from pathlib import Path
from tempfile import TemporaryDirectory

from waitress import create_server

from rowpassage.demo import MAPPING, seed
from rowpassage.plans import plan, write_json
from rowpassage.target import connect, dry_run, migrate
from rowpassage.web import build_app
from scripts.postgres_fixture import local_cluster


def stop(_sig, _frame):
    raise KeyboardInterrupt


def main():
    signal.signal(signal.SIGTERM, stop)
    with TemporaryDirectory(prefix="rp-browser-") as folder:
        root = Path(folder)
        seed(root / "legacy.sqlite")
        workspace = root / "work"
        p = plan(root / "legacy.sqlite", workspace, "rp_browser", MAPPING)
        with local_cluster() as dsn, connect(dsn) as conn:
            write_json(workspace / "dry-run.json", dry_run(conn, p, workspace / "source.sqlite"))
            write_json(workspace / "apply.json", migrate(conn, p, workspace / "source.sqlite"))
        app = create_server(build_app(workspace), host="127.0.0.1", port=0, threads=2)
        try:
            print(json.dumps({"url": f"http://127.0.0.1:{app.effective_port}"}), flush=True)
            app.run()
        except KeyboardInterrupt:
            pass
        finally:
            app.close()


if __name__ == "__main__":
    main()
