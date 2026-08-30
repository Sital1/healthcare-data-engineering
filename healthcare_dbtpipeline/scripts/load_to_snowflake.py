"""
DEPRECATED shim. The ingest logic moved to the `ingest` package.

    python scripts/load_to_snowflake.py                 -> python -m ingest load --mode replace
    python scripts/load_to_snowflake.py --late-arriving  -> python -m ingest load --mode append

Run `python -m ingest --help` (with scripts/ on PYTHONPATH, cwd = repo root so
dlt finds .dlt/secrets.toml) for delta batches, scenarios, validation, and the
watermark tools. Kept only so old notes / muscle memory keep working.
"""

import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = Path(__file__).resolve().parent

if __name__ == "__main__":
    mode = "append" if "--late-arriving" in sys.argv[1:] else "replace"
    cmd = [sys.executable, "-m", "ingest", "load", "--mode", mode, "--tables", "all"]
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(
        [str(SCRIPTS_DIR), os.environ.get("PYTHONPATH", "")]).rstrip(os.pathsep)}
    print(f"[shim] delegating to: {' '.join(cmd[1:])}", file=sys.stderr)
    sys.exit(subprocess.call(cmd, cwd=str(REPO_ROOT), env=env))
