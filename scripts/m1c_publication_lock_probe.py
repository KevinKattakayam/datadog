#!/usr/bin/env python3
"""Fixture-only holder for the actual C4 task-owned publisher lock."""

import fcntl
import os
from pathlib import Path
import sys
import time

root, ready, release = map(Path, sys.argv[1:4])
fd = os.open(root / "publisher.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
try:
    fcntl.flock(fd, fcntl.LOCK_EX)
    ready.write_text("owned\n")
    deadline = time.monotonic() + 15
    while not release.exists():
        if time.monotonic() > deadline:
            raise SystemExit("publication lock probe timed out")
        time.sleep(0.05)
finally:
    fcntl.flock(fd, fcntl.LOCK_UN)
    os.close(fd)
