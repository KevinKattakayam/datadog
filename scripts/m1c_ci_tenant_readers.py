#!/usr/bin/env python3
"""Provision only the two synthetic C4 fixture tenants with matching SQL policy."""

import hashlib
import os
from pathlib import Path
import stat
import subprocess
import sys


TABLES = ("metrics", "metrics_hourly", "metrics_daily", "alerts", "cardinality_hourly")


def main() -> None:
    if len(sys.argv) < 4 or sys.argv[3] != "--":
        raise SystemExit("usage: ALPHA_FILE BETA_FILE -- ADMIN_CLIENT...")
    client = sys.argv[4:]
    if not client:
        raise SystemExit("admin client required")
    statements = []
    for suffix, tenant, path in (("tenanta", "tenant-a", Path(sys.argv[1])),
                                 ("tenantb", "tenant-b", Path(sys.argv[2]))):
        mode = path.stat()
        if (path.is_symlink() or not stat.S_ISREG(mode.st_mode) or mode.st_uid != os.geteuid()
                or stat.S_IMODE(mode.st_mode) != 0o600):
            raise SystemExit("private fixture credential required")
        user = f"tenant_{suffix}_ro"
        existing = subprocess.run(client + ["--query", f"SELECT count() FROM system.users WHERE name='{user}'"],
                                  capture_output=True, text=True, check=True, timeout=30)
        if existing.stdout.strip() != "0":
            raise SystemExit("fixture reader already exists; do not silently rebind")
        secret = path.read_bytes().removesuffix(b"\n")
        if not secret or any(byte in secret for byte in (b"\n", b"\r", b"\x00")):
            raise SystemExit("invalid fixture credential")
        statements.append(f"CREATE USER {user} IDENTIFIED WITH sha256_hash BY '{hashlib.sha256(secret).hexdigest()}'")
        for table in TABLES:
            statements.append(f"CREATE ROW POLICY {user}_{table} ON observability.{table} "
                              f"AS RESTRICTIVE FOR SELECT USING tenant_id = '{tenant}' TO {user}")
            statements.append(f"GRANT SELECT ON observability.{table} TO {user}")
    result = subprocess.run(client + ["--multiquery"], input=";\n".join(statements) + ";\n",
                            text=True, capture_output=True, timeout=45)
    if result.returncode:
        raise SystemExit("fixture tenant provisioning failed; inspect task-only diagnostics")
    print("synthetic tenant-a and tenant-b readers provisioned with matching SQL policies")


if __name__ == "__main__":
    main()
