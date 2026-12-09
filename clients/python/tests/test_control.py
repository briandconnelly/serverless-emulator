"""Control client tests that run without Docker."""

import httpx
import pytest
from testcontainers_runpod_serverless.control import EmulatorControl


def _control(handler: httpx.MockTransport) -> EmulatorControl:
    control = EmulatorControl("http://control.invalid", "token")
    control._client = httpx.Client(base_url="http://control.invalid", transport=handler)
    return control


def test_workers_round_trip() -> None:
    roster = [{"workerId": "w1", "firstPollAt": 0}]

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.path == "/_emulator/v1/endpoints/ep1/workers"
        return httpx.Response(200, json={"workers": roster})

    assert _control(httpx.MockTransport(handler)).workers("ep1") == roster


def test_wait_lb_worker_ready_raises_timeout_error_when_a_check_outlasts_the_budget() -> None:
    answers = iter([httpx.Response(200, json={"health": "unhealthy"})])

    def handler(request: httpx.Request) -> httpx.Response:
        answer = next(answers, None)
        if answer is None:
            raise httpx.ReadTimeout("check outlasted the budget", request=request)
        return answer

    control = _control(httpx.MockTransport(handler))
    with pytest.raises(TimeoutError, match=r"last health: unhealthy"):
        control.wait_lb_worker_ready("endpoint", "worker-1", timeout=5.0)
