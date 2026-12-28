#!/usr/bin/env python3
"""Provision C4's two least-privilege ClickHouse identities from task-only files."""

import hashlib
import os
from pathlib import Path
import stat
import subprocess
import sys


def provision(publisher: Path, reader: Path, admin: list[str]) -> None:
    if not admin:
        raise ValueError("administrative clickhouse-client command required")
    statements = []
    for name, path in (("m1c_publisher", publisher), ("m1c_internal_reader", reader)):
        mode = path.stat()
        if path.is_symlink() or not stat.S_ISREG(mode.st_mode) or mode.st_uid != os.geteuid() or stat.S_IMODE(mode.st_mode) != 0o600:
            raise ValueError("credential file must be private")
        secret = path.read_bytes().removesuffix(b"\n")
        if not secret or any(char in secret for char in (b"\n", b"\r", b"\x00")):
            raise ValueError("invalid task credential")
        digest = hashlib.sha256(secret).hexdigest()
        statements.append(f"CREATE USER IF NOT EXISTS {name} IDENTIFIED WITH sha256_hash BY '{digest}'")
    for table in ("m1c_rebuilds_v1", "m1c_rows_v1", "m1c_publications_v1"):
        statements.append(f"GRANT SELECT, INSERT ON observability.{table} TO m1c_publisher")
        statements.append(f"GRANT SELECT ON observability.{table} TO m1c_internal_reader")
    sql = ";\n".join(statements) + ";\n"
    result = subprocess.run(admin + ["--multiquery"], input=sql, text=True,
                            capture_output=True, timeout=45)
    if result.returncode:
        raise RuntimeError("C4 role provisioning failed; inspect task-only diagnostics")


if __name__ == "__main__":
    try:
        separator = sys.argv.index("--")
        if separator != 3:
            raise ValueError("usage: PUBLISHER_PASSWORD_FILE READER_PASSWORD_FILE -- ADMIN_CLIENT")
        provision(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[4:])
        print("C4 publication roles provisioned")
    except (ValueError, OSError, subprocess.TimeoutExpired, RuntimeError) as exc:
        print(f"C4 role provisioning rejected: {type(exc).__name__}", file=sys.stderr)
        raise SystemExit(2) from None
