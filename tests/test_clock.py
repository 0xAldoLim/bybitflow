import time

import pytest

from bybit_flow import clock
from bybit_flow.storage import now_ms


@pytest.fixture(autouse=True)
def fresh_clock():
    clock.reset()
    yield
    clock.reset()


def advance(monkeypatch, seconds):
    start = time.monotonic()
    monkeypatch.setattr(clock.time, "monotonic", lambda: start + seconds)


def test_no_correction_by_default():
    assert clock.offset_ms() == 0
    assert abs(now_ms() - time.time_ns() // 1_000_000) <= 2


def test_small_or_unreliable_differences_are_ignored():
    assert clock.discipline(120, 80) is False  # Inside the deadband.
    assert clock.discipline(600, 1400) is False  # Within half the round trip.
    assert clock.discipline(900, 4000) is False  # Request too slow to locate exchange time.
    assert clock.discipline(None, 80) is False and clock.discipline(900, None) is False
    assert clock.target_ms() == 0


def test_host_ahead_is_slewed_back_without_a_jump(monkeypatch):
    # Local time 1.7 s ahead of the exchange, as measured on the production host.
    assert clock.discipline(1700, 120) is True
    assert clock.target_ms() == -1700
    assert clock.offset_ms() in (0, -1)  # Nothing applied yet: no jump.
    advance(monkeypatch, 10)
    assert clock.offset_ms() == -200  # 20 ms per second.
    advance(monkeypatch, 200)
    assert clock.offset_ms() == -1700  # Reaches the target and stays there.


def test_application_time_never_runs_backwards_while_slewing(monkeypatch):
    clock.discipline(1700, 120)
    real = time.time_ns()
    readings = []
    for step in range(0, 120):
        advance(monkeypatch, step)
        monkeypatch.setattr(
            clock.time, "time_ns", lambda step=step: real + step * 1_000_000_000, raising=False
        )
        readings.append(real // 1_000_000 + step * 1000 + clock.offset_ms())
    assert all(b > a for a, b in zip(readings, readings[1:]))


def test_follow_up_measurement_refines_once_the_clock_has_settled(monkeypatch):
    clock.discipline(1700, 100)
    advance(monkeypatch, 200)
    assert clock.offset_ms() == -1700
    # A later check, taken on the settled clock, finds it still 300 ms ahead.
    assert clock.discipline(300, 100, measured_age_s=5) is True
    assert clock.target_ms() == -2000


def test_measurements_taken_during_a_correction_are_skipped(monkeypatch):
    # Reproduces the overshoot seen in production: the clock was 1.7 s ahead, and a
    # sample taken halfway through the 85 s correction still read +850 ms.
    clock.discipline(1700, 100)
    advance(monkeypatch, 60)
    assert clock.discipline(500, 100, measured_age_s=10) is False  # Still slewing.
    advance(monkeypatch, 40)  # Settled 15 s ago; this sample is 30 s old, so it predates that.
    assert clock.discipline(500, 100, measured_age_s=30) is False
    assert clock.target_ms() == -1700
    assert clock.discipline(200, 100, measured_age_s=5) is True  # Taken on the settled clock.
    assert clock.target_ms() == -1900


def test_a_broken_host_clock_is_not_masked():
    assert clock.discipline(45_000, 100) is False
    assert clock.target_ms() == 0


def test_a_slow_reply_on_a_correct_clock_is_not_skew():
    # Production case: the reply took 4.8 s; the exchange stamped it early in that window.
    assert clock.definite_skew_ms(0, 4775, 300) == 0
    assert clock.definite_skew_ms(0, 4775, 4700) == 0
    assert clock.definite_skew_ms(10_000, 10_300, 10_150) == 0


def test_a_wrong_clock_is_still_detected():
    # Local clock 5 s ahead of the exchange, fast reply.
    assert clock.definite_skew_ms(105_000, 105_200, 100_100) == 4900
    # Local clock 5 s behind.
    assert clock.definite_skew_ms(95_000, 95_200, 100_100) == 4900
    # 2.5 s ahead with a slow 1 s reply: still 2 s beyond what the delay explains.
    assert clock.definite_skew_ms(102_500, 103_500, 100_500) == 2000
