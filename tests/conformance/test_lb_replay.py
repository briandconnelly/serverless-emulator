"""Offline LB replay: captures report scenario time, not loopback wall time."""

import httpx
import pytest

from conformance.lb_replay import LB_REPLAY_TIME_SCALE, LbReplayTarget
from conformance.targets import Capture, EmulatorTarget, TransportFailure


def test_lb_stream_capture_times_are_scaled_back(monkeypatch: pytest.MonkeyPatch) -> None:
    wall = Capture(200, "text/event-stream", 3, [(5, "data: one"), (55, "data: two")], False, 60)

    def fake_stream(self, *args, **kwargs) -> Capture:
        return wall

    monkeypatch.setattr(EmulatorTarget, "lb_stream", fake_stream)
    with httpx.Client() as client, httpx.Client() as control:
        target = LbReplayTarget(client, control)
        capture = target.lb_stream("endpoint", "GET", "/sse", max_s=60, max_bytes=1024)
    assert isinstance(capture, Capture)
    scale = 1 / LB_REPLAY_TIME_SCALE
    assert capture.headers_ms == round(3 * scale)
    assert capture.lines == [(round(5 * scale), "data: one"), (round(55 * scale), "data: two")]
    assert capture.elapsed_ms == round(60 * scale)
    assert (capture.status, capture.cut_short) == (200, False)


def test_lb_stream_transport_failure_passes_through(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = TransportFailure("connect")
    monkeypatch.setattr(EmulatorTarget, "lb_stream", lambda self, *args, **kwargs: failure)
    with httpx.Client() as client, httpx.Client() as control:
        target = LbReplayTarget(client, control)
        assert target.lb_stream("endpoint", "GET", "/", max_s=1, max_bytes=1) is failure
