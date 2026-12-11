import shutil
import subprocess
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory


@contextmanager
def local_cluster():
    for command in ("initdb", "pg_ctl"):
        if shutil.which(command) is None:
            raise RuntimeError("PostgreSQL native tools are required for local verification")
    with TemporaryDirectory(prefix="rp-pg-", dir="/tmp") as temp:
        root = Path(temp)
        db = root / "db"
        socket = root / "sock"
        socket.mkdir(mode=0o700)
        subprocess.run(
            [
                "initdb",
                "-D",
                str(db),
                "-U",
                "rpcheck",
                "--auth-local=trust",
                "--auth-host=reject",
                "--no-locale",
                "-E",
                "UTF8",
            ],
            capture_output=True,
            check=True,
            timeout=45,
        )
        params = f"-c listen_addresses='' -c shared_buffers=32MB -c max_connections=12 -k {socket}"
        subprocess.run(
            [
                "pg_ctl",
                "-D",
                str(db),
                "-l",
                str(root / "postgres.log"),
                "-o",
                params,
                "-w",
                "start",
            ],
            capture_output=True,
            check=True,
            timeout=35,
        )
        try:
            yield f"host={socket} dbname=postgres user=rpcheck"
        finally:
            subprocess.run(
                ["pg_ctl", "-D", str(db), "-m", "fast", "-w", "stop"],
                capture_output=True,
                check=True,
                timeout=35,
            )
