"""SIGTERM/SIGINT must not crash a process that is mid-write to stdout.

``signal_handler`` runs between bytecodes of the main thread. If it writes to stdout while the
main thread is inside a stdout write that was interrupted by the signal, CPython raises
``RuntimeError: reentrant call inside <stdout>`` and the graceful shutdown turns into a crash.

The child below blocks in a stdout write (the parent does not read the pipe until after the
signal), so the signal is delivered while the buffered writer holds its lock. The handler must
only record the request; the receipt is logged from normal code via ``announce_shutdown``.
"""

from __future__ import annotations

import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]

CHILD = r"""
import signal
import sys

from graphinator import graphinator as g

signal.signal(signal.SIGTERM, g.signal_handler)
signal.signal(signal.SIGINT, g.signal_handler)

sys.stderr.write("ready\n")
sys.stderr.flush()

chunk = "x" * 65536 + "\n"
while not g.shutdown_requested:
    # Blocks once the pipe is full, because the parent reads stdout only after the signal.
    sys.stdout.write(chunk)

g.announce_shutdown()
sys.stdout.flush()
sys.stderr.write("graceful\n")
sys.stderr.flush()
"""


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signal delivery")
@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_signal_during_stdout_write_exits_gracefully(sig: signal.Signals) -> None:
    proc = subprocess.Popen(  # noqa: S603 -- fixed argv: this interpreter running a constant script
        [sys.executable, "-c", CHILD],
        cwd=REPO_ROOT,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stderr is not None
        assert proc.stderr.readline().strip() == "ready"
        # Give the child time to reach the blocked write before the signal arrives.
        time.sleep(0.5)
        proc.send_signal(sig)
        time.sleep(0.2)
        out, err = proc.communicate(timeout=30)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()

    assert "reentrant" not in err, err
    assert "Traceback" not in err, err
    assert proc.returncode == 0, err
    assert "graceful" in err
    assert "Received signal" in out
