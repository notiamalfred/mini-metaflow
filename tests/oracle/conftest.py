import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def discover_oracle():
    py = os.environ.get("MINI_METAFLOW_ORACLE_PYTHON") or str(
        ROOT / ".venv-oracle" / "bin" / "python"
    )
    if not Path(py).is_file():
        return None, "oracle interpreter not found at %s (run tools/setup_oracle.sh)" % py
    try:
        proc = subprocess.run(
            [py, "-c", "import metaflow; print(metaflow.__version__)"],
            capture_output=True,
            text=True,
            timeout=30,
        )
    except Exception as exc:  # pragma: no cover
        return None, "failed to launch oracle interpreter: %s" % exc
    if proc.returncode != 0:
        return None, "metaflow import failed: %s" % (
            (proc.stderr or proc.stdout).strip()[-300:]
        )
    return py, proc.stdout.strip()


@pytest.fixture(scope="session")
def oracle_python():
    py, info = discover_oracle()
    if py is None:
        pytest.skip("real Metaflow oracle unavailable: %s" % info)
    return py
