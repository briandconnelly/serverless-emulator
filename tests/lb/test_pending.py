"""`pendingLb` counts relays whose processing deadline is armed, so manual-clock tests can
tell when an external request is waiting for the 330 s deadline."""

from collections.abc import Iterator

import httpx
import pytest

from serverless_emulator.spec import Spec
from tests.jobs.test_routes import AUTH, Background, wait_until
from tests.lb.conftest import Lb, Upstream, _running_lb


@pytest.fixture
def lb_manual_worker(spec: Spec, upstream: Upstream) -> Iterator[Lb]:
    """Manual clock, default timings (330 s processing timeout), one ready worker."""
    with _running_lb(spec, upstream, manual=True) as value:
        yield value


def test_pending_counts_armed_deadline_until_it_fires(lb_manual_worker: Lb) -> None:
    lb = lb_manual_worker
    with httpx.Client(trust_env=False, headers=AUTH, timeout=10) as client:
        assert lb.state.lb.pending() == 0
        request = Background(lambda: client.get(lb.url("/slow-headers")))
        wait_until(lambda: lb.state.lb.pending() > 0)
        lb.state.scheduler.advance(330_000)
        response = request.join()
    assert response.status_code == 504
    assert response.headers["content-type"].startswith("text/html")
    wait_until(lambda: lb.state.lb.pending() == 0)
    wait_until(lambda: lb.in_flight() == 0)


def test_pending_returns_to_zero_after_normal_response(lb_manual_worker: Lb) -> None:
    lb = lb_manual_worker
    with httpx.Client(trust_env=False, headers=AUTH, timeout=10) as client:
        assert client.get(lb.url("/echo")).status_code == 200
        assert client.get(lb.url("/slow-body")).status_code == 200
    wait_until(lambda: lb.state.lb.pending() == 0)


def test_pending_returns_to_zero_after_shutdown(lb_manual_worker: Lb) -> None:
    lb = lb_manual_worker
    with httpx.Client(trust_env=False, headers=AUTH, timeout=10) as client:
        request = Background(lambda: client.get(lb.url("/slow-headers")))
        wait_until(lambda: lb.state.lb.pending() > 0)
        lb.state.lb.shutdown()
        assert request.join().status_code == 503
    assert lb.state.lb.pending() == 0
