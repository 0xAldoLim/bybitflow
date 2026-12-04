"""The loop sampler names the busy function and tells busy from idle."""

import os
import time

from bybit_flow.loop_profile import LoopSampler


def spin(seconds):
    end = time.perf_counter() + seconds
    while time.perf_counter() < end:
        sum(range(200))


def outer_task(seconds):
    spin(seconds)


def test_sampler_charges_the_innermost_and_outermost_package_function():
    sampler = LoopSampler(interval=0.01, package=os.path.dirname(os.path.abspath(__file__))).start()
    try:
        outer_task(0.4)
        got = sampler.snapshot()
    finally:
        sampler.close()
    assert got["samples"] >= 10 and got["busy_fraction"] > 0.9
    assert got["functions"][0][0] == "test_loop_profile.spin" and got["functions"][0][1] > 0.8
    assert got["lines"][0][0].startswith("test_loop_profile.spin:")
    assert got["tasks"][0][0].startswith("test_loop_profile.")
    assert sampler.snapshot()["samples"] < got["samples"]  # A snapshot starts a new window.


def test_selector_wait_is_idle_and_foreign_code_is_labelled():
    class Code:
        def __init__(self, name, filename):
            self.co_name, self.co_filename = name, filename

    class Frame:
        def __init__(self, name, filename, back=None):
            self.f_code, self.f_lineno, self.f_back = Code(name, filename), 7, back

    sampler = LoopSampler(package="/app/src/bybit_flow")
    loop = Frame("run_forever", "/usr/lib/python3/asyncio/base_events.py")
    sampler.record(Frame("select", "/usr/lib/python3/selectors.py", loop))
    sampler.record(Frame("dumps", "/usr/lib/python3/json/__init__.py", loop))
    task = Frame("monitor", "/app/src/bybit_flow/operational.py", loop)
    sampler.record(
        Frame(
            "dumps",
            "/usr/lib/python3/json/__init__.py",
            Frame("offer", "/app/src/bybit_flow/storage.py", task),
        )
    )
    got = sampler.snapshot()
    assert got["samples"] == 3 and got["busy_fraction"] == round(2 / 3, 4)
    assert dict(got["functions"]) == {
        "storage.offer": round(1 / 3, 4),
        "(outside this package)": round(1 / 3, 4),
    }
    assert got["tasks"] == [["operational.monitor", round(1 / 3, 4)]]
    assert got["callers"] == [["operational.monitor:7 > storage.offer", round(1 / 3, 4)]]
    assert LoopSampler().snapshot() == dict(
        samples=0,
        interval_ms=250,
        busy_fraction=None,
        functions=[],
        lines=[],
        tasks=[],
        callers=[],
        background=[],
    )


def test_sampler_never_keeps_a_frame_alive_after_its_function_returns():
    import weakref

    class Local:
        pass

    def work():
        held = Local()
        spin(0.003)
        return weakref.ref(held)

    sampler = LoopSampler(interval=0.001, package=os.path.dirname(os.path.abspath(__file__))).start()
    try:
        # A kept frame would keep `held` alive, as it would a database cursor.
        assert all(work()() is None for _ in range(300))
        assert sampler.snapshot()["samples"] > 10
    finally:
        sampler.close()


def test_busy_background_threads_are_named_and_waiting_ones_are_not():
    import threading

    stop = threading.Event()
    worker = threading.Thread(target=lambda: [spin(0.01) for _ in iter(stop.is_set, True)], daemon=True)
    waiter = threading.Thread(target=stop.wait, daemon=True)
    sampler = LoopSampler(interval=0.01, package=os.path.dirname(os.path.abspath(__file__))).start()
    try:
        worker.start(), waiter.start()
        time.sleep(0.4)
        got = sampler.snapshot()
    finally:
        stop.set()
        sampler.close()
    assert got["background"] and got["background"][0][0].startswith("test_loop_profile.spin:")
    assert all("wait" not in name for name, _ in got["background"])
