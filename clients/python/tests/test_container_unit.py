"""`RunpodServerlessEmulator` teardown, without Docker."""

from typing import Any

import pytest
from docker.errors import NotFound
from testcontainers.core.container import DockerContainer
from testcontainers_runpod_serverless import RunpodServerlessEmulator


class FlakyNetwork:
    def __init__(self, failures: int) -> None:
        self.failures = failures
        self.removed = False

    def remove(self) -> None:
        if self.failures:
            self.failures -= 1
            raise RuntimeError("network busy")
        self.removed = True


def test_failed_removal_keeps_handles_for_a_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    outcomes: list[Exception | None] = [RuntimeError("daemon unavailable"), None]

    def stop(self: DockerContainer, force: bool = True, delete_volume: bool = True) -> None:
        outcome = outcomes.pop(0)
        if outcome is not None:
            raise outcome

    monkeypatch.setattr(DockerContainer, "stop", stop)
    emulator = RunpodServerlessEmulator()
    container: Any = object()
    network = FlakyNetwork(failures=1)
    fake_network: Any = network
    emulator._container = container
    emulator._owned_network = emulator._network = fake_network

    with pytest.raises(RuntimeError, match="daemon unavailable"):
        emulator.stop()
    assert emulator._container is container
    assert emulator._owned_network is network

    emulator.stop()
    assert emulator._container is None
    assert emulator._owned_network is None
    assert network.removed


def test_already_removed_resources_count_as_removed(monkeypatch: pytest.MonkeyPatch) -> None:
    def stop(self: DockerContainer, force: bool = True, delete_volume: bool = True) -> None:
        raise NotFound("gone")

    monkeypatch.setattr(DockerContainer, "stop", stop)
    emulator = RunpodServerlessEmulator()
    fake_container: Any = object()
    emulator._container = fake_container
    emulator.stop()
    assert emulator._container is None
