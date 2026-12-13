"""The in-memory copies of the research kv lists store exactly what the old code stored."""

import random
from types import SimpleNamespace

import pytest

from bybit_flow.models import Candle
from bybit_flow.quality_v211 import number
from bybit_flow.research_v212 import DAY, remember_volume, suppression, volume_cache
from bybit_flow.scanner_discovery import MarketDiscoveryCoordinator
from bybit_flow.storage import Store

STRUCTURES = "structural-observations-v211"
INDEX = "relative-volume-v212-index"
KEYS = (
    "structure_event_id",
    "event_start_ms",
    "reference_high",
    "reference_low",
    "range_state",
    "breakout_state",
    "accepted",
    "reclaimed",
    "reclaim_delay_bars",
    "retest_delay_bars",
    "retest_held",
    "research_state",
    "candidate_event",
    "reasons",
)


# Reference: the function bodies as they were before the in-memory copies.
def old_remember_structures(store, instrument, horizon, observations, now):
    rows = store.get("structural-observations-v211", [])
    keys = KEYS
    for observation in observations:
        if observation.get("diagnostic_suppression"):
            suppression(
                store,
                observation["existing"],
                observation["observed"],
                source=instrument.exchange,
                symbol=instrument.symbol,
                horizon=horizon,
                family=observation["family"],
                direction=observation["direction"],
                now=now,
                reason="earlier anchor represents production event",
            )
            continue
        value = {k: observation.get(k) for k in keys}
        value.update(
            source=instrument.exchange,
            symbol=instrument.symbol,
            horizon=horizon,
            family=observation["family"],
            direction=observation["direction"],
            at_ms=now,
        )
        identity = (value["source"], value["symbol"], horizon, value["structure_event_id"])
        previous = next(
            (
                x
                for x in reversed(rows)
                if (x["source"], x["symbol"], x["horizon"], x["structure_event_id"]) == identity
            ),
            None,
        )
        if previous is None or any(previous.get(k) != value.get(k) for k in keys):
            rows.append(value)
    if observations:
        store.put("structural-observations-v211", rows[-400:])


def old_remember_volume(store, source, symbol, interval, bars, asof):
    key = f"relative-volume-v212:{source}:{symbol}:{interval}"
    previous = store.get(key, [])
    rows = {r["start"]: r for r in previous if asof - 30 * DAY <= r["start"] and r["end"] <= asof}
    for b in bars:
        if (
            b.interval == interval
            and b.end <= asof
            and b.start >= asof - 30 * DAY
            and number(b.volume)
            and b.volume >= 0
        ):
            rows.setdefault(b.start, dict(start=b.start, end=b.end, volume=b.volume))
    buckets = {}
    for r in sorted(rows.values(), key=lambda r: r["start"]):
        bucket = 0 if interval >= DAY else r["start"] % DAY
        buckets.setdefault(bucket, []).append(r)
        buckets[bucket] = buckets[bucket][-21:]
    retained = sorted([r for group in buckets.values() for r in group], key=lambda r: r["start"])
    if retained != previous:
        store.put(key, retained)
    index = store.get("relative-volume-v212-index", [])
    if key not in index:
        index.append(key)
        for old in index[:-128]:
            with store.db:
                store.db.execute("DELETE FROM kv WHERE key=?", (old,))
        store.put("relative-volume-v212-index", index[-128:])
    return retained


def research_rows(store):
    """Every research kv row, as stored bytes."""
    return store.db.execute(
        "SELECT key, payload FROM kv WHERE key LIKE 'structural-%' OR key LIKE 'relative-volume-v212%'"
        " ORDER BY key"
    ).fetchall()


def same_rows(a, b):
    left, right = research_rows(a), research_rows(b)
    assert [tuple(r) for r in left] == [tuple(r) for r in right]


@pytest.fixture
def stores(tmp_path):
    old, new = Store(tmp_path / "old"), Store(tmp_path / "new")
    yield old, new
    old.close()
    new.close()


def sql_log(store):
    statements = []
    store.db.set_trace_callback(statements.append)
    return statements


def random_observation(rng):
    if rng.random() < 0.08:
        return dict(
            diagnostic_suppression=True,
            existing=dict(structure_event_id=f"e{rng.randrange(4)}", event_start_ms=rng.randrange(3)),
            observed=dict(structure_event_id=f"e{rng.randrange(4)}", event_start_ms=rng.randrange(3)),
            family=rng.choice(["breakout_retest", "range_rejection"]),
            direction=rng.choice(["LONG", "SHORT"]),
        )
    return dict(
        structure_event_id=f"s{rng.randrange(40)}",
        event_start_ms=rng.choice([1000, 2000]),
        reference_high=rng.choice([101.5, 102, 102.25]),
        reference_low=99.5,
        range_state=rng.choice(["RANGE", "BREAKOUT"]),
        breakout_state=rng.choice(["BREAKOUT_ACCEPTING", "RETEST_PENDING", None]),
        accepted=rng.choice([True, False]),
        reclaimed=False,
        reclaim_delay_bars=rng.choice([None, 1, 2]),
        retest_delay_bars=None,
        retest_held=rng.choice([True, None]),
        research_state="PENDING",
        candidate_event=rng.choice([True, False]),
        # A tuple is stored as a JSON list; the comparison must see the stored list.
        reasons=rng.choice([[], ["LATE"], ("LATE",)]),
        family=rng.choice(["breakout_retest", "range_rejection"]),
        direction=rng.choice(["LONG", "SHORT"]),
    )


def structure_calls(seed, count):
    rng = random.Random(seed)
    calls, previous = [], None
    for now in range(1, count + 1):
        if previous and rng.random() < 0.25:
            calls.append((previous[0], previous[1], previous[2], now))
            continue
        instrument = SimpleNamespace(exchange="bybit", symbol=rng.choice(["AUSDT", "BUSDT", "CUSDT"]))
        horizon = rng.choice(["CORE_INTRADAY", "SHORT_INTRADAY", "SWING"])
        observations = [random_observation(rng) for _ in range(rng.choice([0, 1, 1, 2, 4]))]
        previous = (instrument, horizon, observations)
        calls.append((instrument, horizon, observations, now))
    return calls


def test_structures_store_exactly_what_the_old_code_stored(stores):
    old, new = stores
    runtime = SimpleNamespace(store=new)
    discovery = MarketDiscoveryCoordinator(runtime)
    calls = structure_calls(7, 700)
    for instrument, horizon, observations, now in calls:
        old_remember_structures(old, instrument, horizon, observations, now)
        assert discovery.remember_structures(instrument, horizon, observations, now) is None
        same_rows(old, new)
        if runtime._structure_memory is not None:
            # A direct reader sees what the in-memory copy holds.
            assert new.get(STRUCTURES) == runtime._structure_memory["rows"]
    assert len(old.get(STRUCTURES)) == 400


def test_unchanged_structures_call_reads_and_writes_nothing(stores):
    _, store = stores
    runtime = SimpleNamespace(store=store)
    discovery = MarketDiscoveryCoordinator(runtime)
    instrument = SimpleNamespace(exchange="bybit", symbol="AUSDT")
    observation = random_observation(random.Random(3))
    observation.pop("diagnostic_suppression", None)
    observation.update(structure_event_id="s1", family="breakout_retest", direction="LONG", reasons=["X"])
    discovery.remember_structures(instrument, "SWING", [observation], 1)
    statements = sql_log(store)
    discovery.remember_structures(instrument, "SWING", [observation], 2)
    discovery.remember_structures(instrument, "SWING", [], 3)
    assert statements == []
    changed = dict(observation, accepted=not observation["accepted"])
    discovery.remember_structures(instrument, "SWING", [changed], 4)
    assert any("kv" in s for s in statements)
    assert [r["accepted"] for r in store.get(STRUCTURES)] == [observation["accepted"], changed["accepted"]]


def test_first_call_with_only_suppressions_writes_the_empty_list(stores):
    old, new = stores
    instrument = SimpleNamespace(exchange="bybit", symbol="AUSDT")
    rng = random.Random(0)
    observations = []
    while len(observations) < 2:
        observation = random_observation(rng)
        if observation.get("diagnostic_suppression"):
            observations.append(observation)
    old_remember_structures(old, instrument, "SWING", observations, 1)
    MarketDiscoveryCoordinator(SimpleNamespace(store=new)).remember_structures(
        instrument, "SWING", observations, 1
    )
    stored = new.db.execute("SELECT payload FROM kv WHERE key=?", (STRUCTURES,)).fetchone()
    assert stored is not None and stored[0] == "[]"
    same_rows(old, new)


def test_first_call_trims_an_oversized_stored_list(stores):
    old, new = stores
    instrument = SimpleNamespace(exchange="bybit", symbol="AUSDT")
    seed = [
        dict({k: None for k in KEYS}, structure_event_id=str(i), source="bybit", symbol="AUSDT")
        | dict(horizon="SWING", family="breakout_retest", direction="LONG", at_ms=i)
        for i in range(450)
    ]
    for store in (old, new):
        store.put(STRUCTURES, seed)
    # The observation repeats the last stored row, so nothing is appended.
    repeat = {k: None for k in KEYS} | dict(
        structure_event_id="449", family="breakout_retest", direction="LONG"
    )
    old_remember_structures(old, instrument, "SWING", [repeat], 500)
    MarketDiscoveryCoordinator(SimpleNamespace(store=new)).remember_structures(
        instrument, "SWING", [repeat], 500
    )
    assert len(new.get(STRUCTURES)) == 400
    same_rows(old, new)


def test_failed_structures_call_rereads_the_store(stores):
    old, new = stores
    runtime = SimpleNamespace(store=new)
    discovery = MarketDiscoveryCoordinator(runtime)
    calls = structure_calls(11, 60)
    for instrument, horizon, observations, now in calls[:30]:
        old_remember_structures(old, instrument, horizon, observations, now)
        discovery.remember_structures(instrument, horizon, observations, now)
    instrument = SimpleNamespace(exchange="bybit", symbol="ZUSDT")
    fresh = dict(random_observation(random.Random(5)), structure_event_id="new", diagnostic_suppression=False)
    broken = dict(fresh, structure_event_id="broken")
    del broken["family"]
    # The first observation is appended in memory before the second one fails.
    for remember in (
        lambda: old_remember_structures(old, instrument, "SWING", [fresh, broken], 99),
        lambda: discovery.remember_structures(instrument, "SWING", [fresh, broken], 99),
    ):
        with pytest.raises(KeyError):
            remember()
    assert runtime._structure_memory is None
    same_rows(old, new)
    # A failed write is dropped the same way.
    for store, remember in (
        (old, lambda: old_remember_structures(old, instrument, "SWING", [fresh], 100)),
        (new, lambda: discovery.remember_structures(instrument, "SWING", [fresh], 100)),
    ):
        store.put = lambda *a: (_ for _ in ()).throw(OSError("disk"))
        with pytest.raises(OSError):
            remember()
        del store.put
    assert runtime._structure_memory is None
    statements = sql_log(new)
    for instrument, horizon, observations, now in calls[30:]:
        old_remember_structures(old, instrument, horizon, observations, now)
        discovery.remember_structures(instrument, horizon, observations, now)
        same_rows(old, new)
    assert any(s.startswith("SELECT payload FROM kv") for s in statements)
    old_remember_structures(old, instrument, "SWING", [fresh], 101)
    discovery.remember_structures(instrument, "SWING", [fresh], 101)
    same_rows(old, new)


def random_bars(rng, interval, asof):
    if rng.random() < 0.1:
        # Warm-up history: a long run of completed bars.
        first = (asof - 12 * DAY) // interval * interval
        starts = range(first, asof, interval)
    else:
        last = asof // interval * interval
        starts = [last - interval * rng.randrange(-1, 6) for _ in range(rng.randrange(0, 6))]
    bars = []
    for start in starts:
        volume = rng.choice([rng.randrange(0, 50), rng.random() * 100, -1.0, float("nan"), True, 0])
        bars.append(Candle(start, rng.choice([interval] * 9 + [60_000]), 1, 1, 1, 1, volume, 1))
    return bars


def volume_calls(seed, count):
    rng = random.Random(seed)
    intervals = [900_000, 3_600_000, 14_400_000, DAY]
    symbols = [f"S{i}USDT" for i in range(45)]
    asof, calls, previous = 40 * DAY, [], None
    for _ in range(count):
        asof += rng.choice([0, 300_000, 900_000, 3_600_000])
        if previous and rng.random() < 0.2:
            # The same market again, at the same or a later time.
            calls.append(previous[:4] + (asof if rng.random() < 0.5 else previous[4],))
            continue
        symbol = rng.choice(symbols[:6] if rng.random() < 0.6 else symbols)
        interval = rng.choice(intervals)
        previous = ("bybit", symbol, interval, random_bars(rng, interval, asof), asof)
        calls.append(previous)
    return calls


def test_volume_stores_and_returns_exactly_what_the_old_code_did(stores):
    old, new = stores
    cache = {}
    calls = volume_calls(17, 600)
    for source, symbol, interval, bars, asof in calls:
        expected = old_remember_volume(old, source, symbol, interval, bars, asof)
        assert remember_volume(new, source, symbol, interval, bars, asof, cache) == expected
        same_rows(old, new)
        for key, value in cache.items():
            if isinstance(key, str):
                assert new.get(key, []) == value
    index = old.get(INDEX)
    assert len(index) == 128
    # An empty list is never written, so some indexed keys have no row.
    assert 0 < sum(1 for r in research_rows(old) if r[0].startswith("relative-volume-v212:")) <= 128
    assert all(k in index for k in cache if isinstance(k, str) and k != INDEX)


def test_unchanged_volume_call_reads_and_writes_nothing(stores):
    _, store = stores
    cache = volume_cache(SimpleNamespace())
    asof = 40 * DAY
    bars = random_bars(random.Random(1), 3_600_000, asof)
    bars.append(Candle(asof - 3_600_000, 3_600_000, 1, 1, 1, 1, 5.0, 1))
    first = remember_volume(store, "bybit", "AUSDT", 3_600_000, bars, asof, cache)
    statements = sql_log(store)
    assert remember_volume(store, "bybit", "AUSDT", 3_600_000, bars, asof, cache) == first
    assert statements == []
    first[0]["volume"] = -5
    assert store.get(f"relative-volume-v212:bybit:AUSDT:{3_600_000}")[0]["volume"] != -5
    assert cache[f"relative-volume-v212:bybit:AUSDT:{3_600_000}"][0]["volume"] != -5


def test_volume_cache_belongs_to_one_store(stores):
    old, new = stores
    cache = {}
    asof = 40 * DAY
    bars = [Candle(asof - 3_600_000, 3_600_000, 1, 1, 1, 1, 5.0, 1)]
    remember_volume(old, "bybit", "AUSDT", 3_600_000, bars, asof, cache)
    assert remember_volume(new, "bybit", "AUSDT", 3_600_000, [], asof, cache) == []
    assert new.get("relative-volume-v212:bybit:AUSDT:3600000") is None
    assert new.get(INDEX) == ["relative-volume-v212:bybit:AUSDT:3600000"]


@pytest.mark.parametrize("failing_key", ["relative-volume-v212:bybit:NEWUSDT:900000", INDEX])
def test_failed_volume_call_rereads_the_store(stores, failing_key):
    old, new = stores
    cache = {}
    calls = volume_calls(23, 300)
    for source, symbol, interval, bars, asof in calls[:150]:
        old_remember_volume(old, source, symbol, interval, bars, asof)
        remember_volume(new, source, symbol, interval, bars, asof, cache)
    asof = calls[150][4]
    bars = [Candle(asof // 900_000 * 900_000 - 900_000, 900_000, 1, 1, 1, 1, 7.5, 1)]
    for store in (old, new):
        real = store.put

        def failing(key, value, real=real):
            if key == failing_key:
                raise OSError("disk")
            return real(key, value)

        store.put = failing
    for remember in (
        lambda: old_remember_volume(old, "bybit", "NEWUSDT", 900_000, bars, asof),
        lambda: remember_volume(new, "bybit", "NEWUSDT", 900_000, bars, asof, cache),
    ):
        with pytest.raises(OSError):
            remember()
    del old.put, new.put
    assert list(cache) == []
    same_rows(old, new)
    statements = sql_log(new)
    expected = old_remember_volume(old, "bybit", "NEWUSDT", 900_000, bars, asof)
    assert remember_volume(new, "bybit", "NEWUSDT", 900_000, bars, asof, cache) == expected
    assert any(s.startswith("SELECT payload FROM kv") for s in statements)
    same_rows(old, new)
    for source, symbol, interval, bars, asof in calls[150:]:
        expected = old_remember_volume(old, source, symbol, interval, bars, asof)
        assert remember_volume(new, source, symbol, interval, bars, asof, cache) == expected
        same_rows(old, new)
