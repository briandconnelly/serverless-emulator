"""The pinned `runpod` SDK, unchanged, reaches only the emulator.

`smoke_script.py` runs in a fresh isolated interpreter (`-I`) with a dummy key and a guard
that refuses every socket destination except the emulator's. The two leak modes are the
positive controls: they point the SDK at production on purpose and must trip the guard.
"""

import asyncio
import os
import signal
import socket
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from serverless_emulator.__main__ import Emulator
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.spec import Spec

SCRIPT = Path(__file__).with_name("smoke_script.py")
CONTROL_TOKEN = "smoke-control-token"
WALL_S = 10.0
SCRIPT_TIMEOUT_S = 60


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_until(predicate: Callable[[], bool], timeout_s: float = 5.0) -> None:
    gate = threading.Event()  # never set: `wait` is a bounded pause, not a sleep
    deadline = timeout_s / 0.01
    while not predicate():
        deadline -= 1
        assert deadline > 0, "condition not reached in time"
        gate.wait(0.01)


class Served:
    """An `Emulator` serving on free loopback ports in a background thread."""

    def __init__(self, spec: Spec) -> None:
        config = EmulatorConfig(clock="manual", control_token=CONTROL_TOKEN)
        self.emulator = Emulator(
            config, spec, host="127.0.0.1", api_port=_free_port(), control_port=_free_port()
        )
        self.api_url = f"http://127.0.0.1:{self.emulator.api_server.config.port}"
        self.control_url = f"http://127.0.0.1:{self.emulator.control_server.config.port}"
        self._error: BaseException | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        servers = (self.emulator.api_server, self.emulator.control_server)
        _wait_until(lambda: all(server.started for server in servers))

    def _run(self) -> None:
        try:
            asyncio.run(self.emulator.serve())
        except BaseException as exc:  # re-raised by stop()
            self._error = exc

    def stop(self) -> None:
        if self._thread.is_alive():
            self.emulator.api_server.handle_exit(signal.SIGTERM, None)
        self._thread.join(WALL_S)
        assert not self._thread.is_alive(), "emulator did not stop in time"
        if self._error is not None:
            raise self._error


@pytest.fixture
def served(spec: Spec) -> Iterator[Served]:
    server = Served(spec)
    try:
        yield server
    finally:
        server.stop()


def run_script(served: Served, mode: str, home: Path) -> subprocess.CompletedProcess[str]:
    """Run `smoke_script.py <mode>` isolated, with only the variables the brief allows."""
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": str(home),
        "RUNPOD_API_KEY": "dummy",
        "CONTROL_URL": served.control_url,
        "CONTROL_TOKEN": CONTROL_TOKEN,
    }
    if mode != "leak-management":
        env["RUNPOD_API_BASE_URL"] = served.api_url
    if mode != "leak-jobs":
        env["RUNPOD_ENDPOINT_BASE_URL"] = f"{served.api_url}/v2"
    return subprocess.run(
        [sys.executable, "-I", str(SCRIPT), mode],
        env=env,
        cwd=home,
        capture_output=True,
        text=True,
        timeout=SCRIPT_TIMEOUT_S,
        check=False,
    )


def test_sdk_reaches_only_the_emulator(served: Served, tmp_path: Path) -> None:
    result = run_script(served, "smoke", tmp_path)
    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    assert "smoke ok" in result.stdout
    assert "GUARD RECORD" not in result.stdout


def test_guard_catches_production_job_calls(served: Served, tmp_path: Path) -> None:
    result = run_script(served, "leak-jobs", tmp_path)
    assert result.returncode != 0, result.stdout
    assert "api.runpod.ai" in result.stdout, result.stdout


def test_guard_catches_production_management_calls(served: Served, tmp_path: Path) -> None:
    result = run_script(served, "leak-management", tmp_path)
    assert result.returncode != 0, result.stdout
    assert "api.runpod.io" in result.stdout, result.stdout
