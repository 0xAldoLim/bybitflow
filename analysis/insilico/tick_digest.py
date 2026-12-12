"""Compact, durable copy of the recorded ticks that research rules need.

The recorder keeps raw segments only until the disk budget is reached (about a
day and a half of market time). This script reads the segments read-only and
appends what a tick-level rule needs to small files that survive that pruning:

    tr|venue|symbol  every public trade: time, price, signed quantity (+ = buyer aggressor)
    lq|venue|symbol  liquidations: time, signed notional (+ = shorts liquidated, - = longs)
    oi|symbol        Binance open interest as polled: time, contracts
    fr|venue|symbol  order-book frames: time, mid, resting notional within 5/10/25 bps per side

It never writes to the research volume. It is incremental: `state.json` holds the
last segment already digested, and each run writes new part files only.

    docker run --rm -v bybitflow_research-data:/app/data:ro \
        -v <repo>/analysis:/work --entrypoint python bybitflow-desk \
        /work/insilico/tick_digest.py /work/ticks

The maintenance service runs the same digest by itself into `<data_dir>/ticks`
(`FLOW_TICK_DIGEST`); this script is the manual form, for any output directory.
The logic lives in `bybit_flow.tick_digest`.
"""

import os
import sys

from bybit_flow.tick_digest import PART_SEGMENTS, digest

SEGMENTS = os.environ.get("FLOW_SEGMENTS", "/app/data/segments")


def main():
    summary = digest(SEGMENTS, sys.argv[1], part_segments=PART_SEGMENTS, log=lambda *a: print(*a, flush=True))
    print(
        summary["no_manifest"],
        "without manifest, newest digested event",
        summary["newest_event_ms"],
        "ms, behind by",
        summary["behind_ms"],
        "ms, largest gap",
        summary["gap_ms"],
        "ms",
        flush=True,
    )


if __name__ == "__main__":
    main()
