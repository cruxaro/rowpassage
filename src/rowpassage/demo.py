import sqlite3
from contextlib import closing
from pathlib import Path

MAPPING = {
    "contracts": {
        "starts": {"type": "date", "transform": "parse_date"},
        "balance": {"type": "numeric", "transform": "parse_decimal"},
        "memo": {"transform": "trim", "rename": "note"},
    }
}
SCHEMA = """
CREATE TABLE clients (id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE, enabled BOOLEAN NOT NULL);
CREATE TABLE contracts (id INTEGER PRIMARY KEY, client_id INTEGER NOT NULL REFERENCES clients(id),
                        starts TEXT NOT NULL, balance TEXT NOT NULL, memo TEXT);
CREATE INDEX contracts_client ON contracts(client_id);
CREATE TABLE payments (contract_id INTEGER REFERENCES contracts(id), sequence INTEGER,
                       token BLOB, PRIMARY KEY(contract_id,sequence)) WITHOUT ROWID;
"""


def seed(path: Path, size=15):
    if path.exists():
        raise ValueError("demo source already exists")
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.executescript(SCHEMA)
        conn.executemany(
            "INSERT INTO clients VALUES (?,?,?)",
            [(row, f"L-{row:05}", row % 2) for row in range(1, size + 1)],
        )
        conn.executemany(
            "INSERT INTO contracts VALUES (?,?,?,?,?)",
            [
                (
                    idx,
                    idx,
                    f"2026-06-{idx % 24 + 1:02}",
                    "1234567890123456789012.123456789012" if idx == 3 else f"{idx * 9}.25",
                    f" agreement {idx} ",
                )
                for idx in range(1, size + 1)
            ],
        )
        conn.executemany(
            "INSERT INTO payments VALUES (?,?,?)",
            [
                (idx, entry, bytes([idx % 256, entry]))
                for idx in range(1, size + 1)
                for entry in (1, 2)
            ],
        )
        conn.commit()
