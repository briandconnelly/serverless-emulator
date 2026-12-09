"""Offline LB replay: captures report scenario time, not loopback wall time; timings and
the hold barrier."""

from dataclasses import fields

import httpx
import pytest

from conformance import lb_replay
from conformance.lb_replay import (
    LB_REPLAY_MIN_CLIENT_TIMEOUT_S,
    LB_REPLAY_TIME_SCALE,
    LbReplayTarget,
    replay_timings,
)
from conformance.targets import Capture, EmulatorTarget, TransportFailure, WsCapture
from serverless_emulator.lb.health import LbTimings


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


def test_ws_capture_times_are_unscaled(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict] = []
    wall = WsCapture(True, 101, None, [(5, "text", 5), (9, "binary", 5)], 1000, "client", 950)

    def fake_websocket(self, endpoint_id: str, path: str, **kwargs) -> WsCapture:
        calls.append(kwargs)
        return wall

    monkeypatch.setattr(EmulatorTarget, "lb_websocket", fake_websocket)
    with httpx.Client() as client, httpx.Client() as control:
        target = LbReplayTarget(client, control)
        capture = target.lb_websocket("endpoint", "/ws", send=("hi",), idle_s=90, max_s=120)
    (call,) = calls
    assert call["idle_s"] == pytest.approx(90 * LB_REPLAY_TIME_SCALE)  # not floored
    assert call["max_s"] == LB_REPLAY_MIN_CLIENT_TIMEOUT_S  # 1.2 s, floored to 2 s
    assert call["send"] == ("hi",)
    scale = 1 / LB_REPLAY_TIME_SCALE
    assert capture.elapsed_ms == round(950 * scale)
    assert capture.received == [(round(5 * scale), "text", 5), (round(9 * scale), "binary", 5)]
    assert (capture.accepted, capture.close_code, capture.closed_by) == (True, 1000, "client")


def test_replay_timings_scale_every_field() -> None:
    live, scaled = LbTimings(), replay_timings()
    for item in fields(LbTimings):
        assert getattr(scaled, item.name) == pytest.approx(
            getattr(live, item.name) * LB_REPLAY_TIME_SCALE
        ), item.name


def test_hold_barrier_waits_for_in_flight() -> None:
    answers = iter([0, 0, 1])
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        workers = [
            {"workerId": "worker-2", "inFlight": 0},
            {"workerId": "worker-1", "inFlight": next(answers)},
        ]
        return httpx.Response(200, json={"workers": workers})

    control = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://control")
    with httpx.Client() as client:
        target = LbReplayTarget(client, control)
        target.lb_hold_started("ep1", "worker-1")
    assert paths == ["/_emulator/v1/endpoints/ep1/lb/workers"] * 3
    control.close()


def test_hold_barrier_raises_when_the_hold_never_arrives(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(lb_replay, "HOLD_BARRIER_TIMEOUT_S", 0.05)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"workers": [{"workerId": "worker-1", "inFlight": 0}]})

    control = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://control")
    with httpx.Client() as client:
        target = LbReplayTarget(client, control)
        with pytest.raises(TimeoutError, match="worker-1"):
            target.lb_hold_started("ep1", "worker-1")
    control.close()


def test_hold_barrier_bounds_each_poll_by_its_budget() -> None:
    timeouts: list[dict[str, float | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        timeouts.append(request.extensions["timeout"])
        return httpx.Response(200, json={"workers": [{"workerId": "worker-1", "inFlight": 1}]})

    control = httpx.Client(
        transport=httpx.MockTransport(handler), base_url="http://control", timeout=150
    )
    with httpx.Client() as client:
        LbReplayTarget(client, control).lb_hold_started("ep1", "worker-1")
    [timeout] = timeouts
    bound = lb_replay.HOLD_BARRIER_TIMEOUT_S
    assert all(value is not None and 0 < value <= bound for value in timeout.values()), timeout
    control.close()


def test_hold_barrier_stalled_poll_is_a_timeout() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("stalled", request=request)

    control = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://control")
    with httpx.Client() as client:
        target = LbReplayTarget(client, control)
        with pytest.raises(TimeoutError, match="worker-1"):
            target.lb_hold_started("ep1", "worker-1")
    control.close()
