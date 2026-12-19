"""Exercise the database layer directly (no server) and show where it hangs, if it does.
Run from the project root:  python scripts/diagnose_db.py
"""
import faulthandler
import os
import platform
import sqlite3
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
tmp = tempfile.mkdtemp()
os.environ["DB_PATH"] = os.path.join(tmp, "jobs.db")
from app import database as d  # noqa: E402

print("python", platform.python_version(), "| sqlite", sqlite3.sqlite_version, "| tmp", tmp)
faulthandler.dump_traceback_later(8, exit=True)  # if anything hangs, print where and exit

d.init_db();                              print("init_db ok")
job, created, _ = d.create_job("diag-1", "{}"); print("create_job ok", created)
job = d.claim_job("diag-worker");         print("claim_job ok", job["status"], "v", job["lease_version"])
print("complete_job", d.complete_job(job["id"], "diag-worker", job["lease_version"]))
print("stats", d.get_stats())
print("ALL OK")
