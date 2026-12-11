"""Where the event loop spends its time, measured from inside the process.

A daemon thread looks at the main thread's stack four times a second and counts which of
this package's functions it is in. The innermost package function gets the sample (so time
inside json, decimal or sqlite is charged to the caller that asked for it), and so does the
outermost one, which names the background task. A stack parked in the selector is idle.

It reads frames only and keeps none: no tracing hook, no I/O and no effect on scheduling. The monitor loop
publishes one bounded summary a minute with the operational health sample.

Shares say where time goes on average; a stall is one long stretch in which the loop ran
nothing else. Once attached, the loop bumps a counter twenty times a second. Samples
taken while the counter stands still belong to one stall, and the longest stalls of the
minute are published with the function, the task and the stack that were on the loop.
"""

import os
import sys
import threading
from collections import Counter

IDLE_FUNCTIONS = {"select", "_poll", "poll"}
# A background thread parked in one of these is waiting for work, not doing it.
WAITING_FUNCTIONS = IDLE_FUNCTIONS | {
    "wait",
    "get",
    "acquire",
    "sleep",
    "_worker",
    "recv",
    "accept",
    "read",
    "_recv_bytes",
}
# Shared plumbing says little on its own; for these the sample also names who called.
PLUMBING = {"db_runtime", "storage"}


class LoopSampler:
    def __init__(self, interval=0.25, package=None):
        self.interval = interval
        self.package = os.path.normcase(package or os.path.dirname(os.path.abspath(__file__)))
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.thread = None
        self.ident = None
        self.beat = self._seen_beat = 0
        self.attached = False
        self._stall = None
        self._reset()

    def _reset(self):
        self.samples = self.idle = 0
        self.functions, self.lines, self.tasks, self.callers = Counter(), Counter(), Counter(), Counter()
        self.others = Counter()
        self.stalls = []

    def attach(self, loop, period=0.05):
        """Let the sampler tell a stalled loop from a busy one. Call on the loop's thread."""

        def bump():
            self.beat += 1
            if not self.stop.is_set():
                loop.call_later(period, bump)

        if not self.attached:
            self.attached = True
            loop.call_soon(bump)
        return self

    def start(self):
        """Call from the thread that runs the event loop."""
        if self.thread is None:
            self.ident = threading.get_ident()
            self.thread = threading.Thread(target=self._run, name="loop-profile", daemon=True)
            self.thread.start()
        return self

    def close(self):
        self.stop.set()

    def _run(self):
        while not self.stop.wait(self.interval):
            # No name may keep the frame across the wait: a held frame keeps its locals alive,
            # and a live SQLite cursor in them makes the next commit fail. record() walks its
            # own argument to None before it returns.
            frames = sys._current_frames()
            beat = self.beat
            stalled = self.attached and beat == self._seen_beat
            self._seen_beat = beat
            self.record(frames.get(self.ident), stalled)
            own = threading.get_ident()
            for ident in list(frames):
                if ident not in (self.ident, own):
                    self.record_other(frames.pop(ident), stalled)
            del frames

    def record_other(self, frame, stalled=False):
        """Background threads: which package function a busy one is in. Waiting is not counted."""
        if frame is None or frame.f_code.co_name in WAITING_FUNCTIONS:
            return
        inner = outside = None
        while frame is not None:
            filename = os.path.normcase(frame.f_code.co_filename)
            if inner is None and filename.startswith(self.package):
                module = os.path.splitext(os.path.basename(filename))[0]
                inner = f"{module}.{frame.f_code.co_name}:{frame.f_lineno}"
            outside = outside or f"{os.path.basename(filename)}:{frame.f_code.co_name}"
            frame = frame.f_back
        with self.lock:
            self.others[inner or f"({outside})"] += 1
            if stalled and self._stall is not None:
                self._stall["background"][inner or f"({outside})"] += 1

    def _end_stall(self):
        """Close the stall in progress. Caller holds the lock."""
        run, self._stall = self._stall, None
        if run is None or run["samples"] < 2:
            return  # One sample without a beat is ordinary scheduling, not a stall.
        self.stalls.append(
            dict(
                ms=int(run["samples"] * self.interval * 1000),
                where=run["where"].most_common(1)[0][0],
                leaf=run["leaf"].most_common(1)[0][0],
                task=run["task"],
                stack=run["stack"],
                background=[name for name, _ in run["background"].most_common(3)],
            )
        )
        self.stalls = sorted(self.stalls, key=lambda s: -s["ms"])[:5]

    def record(self, frame, stalled=False):
        if frame is None:
            return
        idle = frame.f_code.co_name in IDLE_FUNCTIONS
        leaf = f"{os.path.basename(frame.f_code.co_filename)}:{frame.f_code.co_name}:{frame.f_lineno}"
        inner = outer = caller = None
        stack = []
        while frame is not None:
            filename = os.path.normcase(frame.f_code.co_filename)
            if filename.startswith(self.package):
                module = os.path.splitext(os.path.basename(filename))[0]
                here = (f"{module}.{frame.f_code.co_name}", frame.f_lineno)
                inner = inner or here
                outer = here
                if stalled and len(stack) < 8:
                    stack.append(f"{here[0]}:{here[1]}")
                if caller is None and module not in PLUMBING:
                    caller = here
            frame = frame.f_back
        with self.lock:
            if stalled:
                if self._stall is None:
                    self._stall = dict(
                        samples=0, where=Counter(), leaf=Counter(), background=Counter(), task=None, stack=[]
                    )
                run = self._stall
                run["samples"] += 1
                run["where"][f"{inner[0]}:{inner[1]}" if inner else "(outside this package)"] += 1
                run["leaf"][leaf] += 1
                run["task"] = outer[0] if outer else None
                run["stack"] = stack[::-1]
            else:
                self._end_stall()
            self.samples += 1
            if idle:
                self.idle += 1
            elif inner:
                self.functions[inner[0]] += 1
                self.lines[f"{inner[0]}:{inner[1]}"] += 1
                self.tasks[outer[0]] += 1
                if caller and caller != inner:
                    self.callers[f"{caller[0]}:{caller[1]} > {inner[0]}"] += 1
            else:
                self.functions["(outside this package)"] += 1

    def snapshot(self, reset=True, top=15):
        with self.lock:
            samples, idle = self.samples, self.idle
            functions, lines, tasks, callers = self.functions, self.lines, self.tasks, self.callers
            others, stalls = self.others, list(self.stalls)
            if reset:
                self._reset()

        def share(counter, n):
            return (
                [[name, round(count / samples, 4)] for name, count in counter.most_common(n)]
                if samples
                else []
            )

        return dict(
            samples=samples,
            interval_ms=int(self.interval * 1000),
            busy_fraction=round(1 - idle / samples, 4) if samples else None,
            functions=share(functions, top),
            lines=share(lines, top),
            tasks=share(tasks, 10),
            callers=share(callers, top),
            background=share(others, top),
            stalls=stalls,
        )
