import pytest

from serverless_emulator.clock import ManualClock, RealClock, make_clock


def test_manual_clock_starts_at_zero_and_only_moves_forward() -> None:
    clock = ManualClock()
    assert clock.now_ms() == 0
    clock.set_ms(5)
    assert clock.now_ms() == 5
    with pytest.raises(ValueError):
        clock.set_ms(4)
    assert clock.now_ms() == 5


def test_real_clock_is_monotonic_ms() -> None:
    clock = RealClock()
    first = clock.now_ms()
    second = clock.now_ms()
    assert isinstance(first, int)
    assert isinstance(second, int)
    assert second >= first


def test_make_clock() -> None:
    assert isinstance(make_clock("real"), RealClock)
    assert isinstance(make_clock("manual"), ManualClock)
    with pytest.raises(ValueError):
        # Deliberately invalid kind; the Literal type rejects it statically.
        make_clock("wall")  # ty: ignore[invalid-argument-type]
