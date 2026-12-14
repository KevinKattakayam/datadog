#!/usr/bin/env python3
"""Provision one new, non-operator ClickHouse tenant reader, failing closed.

Usage: provision_tenant_reader.py TENANT PASSWORD_FILE -- CLIENT [CLIENT_ARGS...]
CLIENT must be an administrative clickhouse-client command that accepts
--query and --multiquery; SQL and password material are sent only on stdin.
An existing reader is never silently rebound to another tenant.
"""

import hashlib
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

TABLES = ("metrics", "metrics_hourly", "metrics_daily", "alerts", "cardinality_hourly")


def provision(tenant: str, password_file: Path, client: list[str]) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", tenant):
        raise ValueError("tenant must use lowercase SQL-safe identifier characters")
    if not client or "--" in client:
        raise ValueError("an administrative client command is required")
    reader = f"tenant_{tenant}_ro"
    mode = password_file.stat()
    if not stat.S_ISREG(mode.st_mode) or mode.st_uid != os.geteuid() or stat.S_IMODE(mode.st_mode) != 0o600:
        raise ValueError("password file must be owned by this user and mode 0600")
    password = password_file.read_bytes().removesuffix(b"\n")
    if not password or any(c in password for c in (b"\n", b"\r", b"\x00")):
        raise ValueError("invalid password file")
    existing = subprocess.run(client + ["--query", f"SELECT count() FROM system.users WHERE name = '{reader}'"],
                              capture_output=True, text=True, check=True)
    if existing.stdout.strip() != "0":
        raise ValueError("tenant reader already exists; review its grants and policies before rotation")
    password_hash = hashlib.sha256(password).hexdigest()
    statements = [f"CREATE USER {reader} IDENTIFIED WITH sha256_hash BY '{password_hash}'"]
    for table in TABLES:
        statements.append(f"CREATE ROW POLICY tenant_{tenant}_{table} ON observability.{table} "
                          f"AS RESTRICTIVE FOR SELECT USING tenant_id = '{tenant}' TO {reader}")
    statements.extend(f"GRANT SELECT ON observability.{table} TO {reader}" for table in TABLES)
    # No DLQ or V2 ledger grant: dlq_events has no trusted tenant column, and
    # canonical/attempt data are not a tenant-facing M1B query surface.
    sql = ";\n".join(statements) + ";\n"
    result = subprocess.run(client + ["--multiquery"], input=sql, capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError("tenant reader provisioning failed; inspect task-only server diagnostics")
    return reader


if __name__ == "__main__":
    try:
        separator = sys.argv.index("--")
        if separator != 3:
            raise ValueError("usage: TENANT PASSWORD_FILE -- CLIENT...")
        name = provision(sys.argv[1], Path(sys.argv[2]), sys.argv[separator + 1:])
        print(f"provisioned {name} with tenant-scoped SELECT on five tables")
    except (ValueError, OSError, subprocess.CalledProcessError, RuntimeError) as exc:
        print(f"tenant reader provisioning blocked: {type(exc).__name__}", file=sys.stderr)
        raise SystemExit(1) from None
