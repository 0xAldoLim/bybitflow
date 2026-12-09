"""The Insilico families: each rule fires on its own pattern and stays off without its input."""

from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

from bybit_flow import impact_efficiency, insilico, production, reversal_sequence, strategy
from bybit_flow.models import Candle, Trade

HOUR, M15, DAY = 3_600_000, 900_000, 86_400_000


def path(returns, volumes, interval=HOUR, start_price=100.0):
    bars, price = [], start_price
    for i, (r, volume) in enumerate(zip(returns, volumes)):
        close = price * (1 + r)
        bars.append(
            Candle(
                i * interval,
                interval,
                price,
                max(price, close) + 0.01,
                min(price, close) - 0.01,
                close,
                volume,
                0.0,
            )
        )
        price = close
    return bars


def flush_then_turn(scale=1.0):
    quiet = [0.002 * scale * (-1) ** i for i in range(96)]
    return path(
        quiet + [-0.02 * scale, -0.02 * scale, -0.02 * scale, 0.016 * scale],
        [100.0] * 96 + [100, 400, 120, 150],
    )


def test_every_family_is_registered_once_and_reversals_take_the_reversal_path():
    assert strategy.FAMILIES[:4] == (
        "liquidity_sweep",
        "trend_pullback",
        "range_rejection",
        "breakout_retest",
    )
    assert strategy.FAMILIES[4:] == insilico.FAMILIES and len(set(strategy.FAMILIES)) == 11
    assert set(insilico.REVERSALS) | set(insilico.CONTINUATIONS) == set(insilico.FAMILIES)
    for group in (impact_efficiency.REVERSALS, production.REVERSALS, reversal_sequence.FAMILIES):
        assert set(insilico.REVERSALS) <= group
        assert not set(insilico.CONTINUATIONS) & group


def test_beta_knife_trades_bitcoins_signal_on_a_high_beta_symbol_only():
    leader, fast, slow = flush_then_turn(), flush_then_turn(1.5), flush_then_turn(1.0)
    assert round(insilico.beta(fast, leader), 1) == 1.5
    assert insilico.beta_knife("ALTUSDT", fast, leader, True) is True
    assert insilico.beta_knife("ALTUSDT", fast, leader, False) is False
    assert insilico.beta_knife("ALTUSDT", slow, leader, True) is False  # Beta 1.0 is not leverage on Bitcoin.
    assert insilico.beta_knife("BTCUSDT", fast, leader, True) is False  # The leader is not its own vehicle.
    assert insilico.beta_knife("ALTUSDT", fast, leader[:-1], True) is False  # Stale leader bars.
    assert insilico.beta_knife("ALTUSDT", fast, None, True) is False
    assert insilico.beta(fast[-30:], leader) is None  # Too little shared history.


def range_run(volumes, direction=1):
    bars = [Candle(i * M15, M15, 100.0, 100.5, 99.5, 100.0, 0.0, 0.0) for i in range(100 - len(volumes))]
    price = 100.0
    for volume in volumes:
        close = price + direction * 2.5
        i = len(bars)
        bars.append(
            Candle(i * M15, M15, price, max(price, close) + 0.1, min(price, close) - 0.1, close, volume, 0.0)
        )
        price = close
    return bars


def test_range_bars_join_rising_volume_and_fade_falling_volume():
    assert insilico.range_bar_sides(range_run([10, 20, 30])) == {"range_bar_momentum": 1}
    assert insilico.range_bar_sides(range_run([10, 20, 30], -1)) == {"range_bar_momentum": -1}
    assert insilico.range_bar_sides(range_run([40, 30, 20, 10])) == {"range_bar_exhaustion": -1}
    assert insilico.range_bar_sides(range_run([30, 10, 20])) == {}
    stale = range_run([10, 20, 30, 0])[:-1] + [Candle(99 * M15, M15, 107.5, 107.6, 107.4, 107.5, 5.0, 0.0)]
    assert insilico.range_bar_sides(stale) == {}  # The run did not complete on the newest bar.
    assert insilico.range_bar_sides(range_run([10, 20, 30])[-40:]) == {}  # Too little history.


def tape(window_prices, window_side="Buy", window_size="50"):
    now = 10 * HOUR
    trades = [
        Trade(
            "X",
            now - HOUR + i * 5_000,
            0,
            f"h{i}",
            "Buy" if i % 2 else "Sell",
            Decimal("100.10" if i % 2 else "100"),
            Decimal(1),
        )
        for i in range(700)
        if now - HOUR + i * 5_000 < now - 60_000
    ]
    trades += [
        Trade("X", now - 50_000 + i * 4_000, 0, f"w{i}", window_side, Decimal(str(p)), Decimal(window_size))
        for i, p in enumerate(window_prices)
    ]
    return trades, now


def test_large_one_sided_trades_are_conviction_when_price_follows_and_absorption_when_it_does_not():
    rising = [100 + 0.05 * i for i in range(10)]
    flat = [100.0] * 10
    trades, now = tape(rising)
    assert insilico.tape_sides(trades, now, now - 2 * HOUR) == {"size_conviction": 1}
    trades, now = tape(flat)
    assert insilico.tape_sides(trades, now, now - 2 * HOUR) == {"size_absorption": -1}
    trades, now = tape(flat, "Sell")
    assert insilico.tape_sides(trades, now, now - 2 * HOUR) == {"size_absorption": 1}
    trades, now = tape(rising, window_size="0.5")  # Nothing large in the window.
    assert insilico.tape_sides(trades, now, now - 2 * HOUR) == {}
    trades, now = tape(rising)
    assert insilico.tape_sides(trades, now, now - HOUR // 2) == {}  # Tape does not cover the hour.
    assert insilico.tape_sides(trades[-10:], now, now - 2 * HOUR) == {}


def yesterday():
    bars = []
    for i in range(96):
        if i < 48:
            low, high = 100.0, 101.0
        elif i == 48:
            low, high = 101.0, 103.0  # One 15-minute bar crosses two points: single prints.
        else:
            low, high = 103.0, 104.0
        bars.append(Candle(DAY + i * M15, M15, 100.0 if i == 0 else low, high, low, high, 1.0, 0.0))
    return bars


def test_single_print_gap_points_at_the_far_edge_from_outside_the_zone():
    asof = 2 * DAY + HOUR
    side, edge = insilico.single_print_gap(yesterday(), 100.5, asof)
    assert side == 1 and abs(edge - 103.0) < 0.15
    side, edge = insilico.single_print_gap(yesterday(), 103.5, asof)
    assert side == -1 and abs(edge - 101.0) < 0.2
    assert insilico.single_print_gap(yesterday(), 102.0, asof) is None  # Inside the zone.
    assert insilico.single_print_gap(yesterday(), 90.0, asof) is None  # More than 3% away.
    assert insilico.single_print_gap(yesterday()[:-4], 100.5, asof) is None  # Yesterday incomplete.
    assert insilico.single_print_gap(None, 100.5, asof) is None


def test_observe_reports_each_rule_with_its_side_and_detail():
    leader, fast = flush_then_turn(), flush_then_turn(1.5)
    told = insilico.observe(
        "ALTUSDT", fast, range_run([10, 20, 30]), 1.0, fast[-1].end, leader, {"size_conviction": -1}
    )
    assert told["beta_knife"][0] == 1 and told["beta_knife"][1]["leader"] == "BTCUSDT"
    assert told["range_bar_momentum"] == (1, {}) and told["size_conviction"] == (-1, {})
    assert "gap_fill" not in told
    assert insilico.observe("ALTUSDT", fast[:20], range_run([1, 1, 1]), 1.0, 0) == {}


def test_scanner_inputs_come_only_from_what_is_already_held():
    from bybit_flow.scanner_discovery import insilico_inputs

    leader = flush_then_turn()
    trades, now = tape([100 + 0.05 * i for i in range(10)])
    live = SimpleNamespace(trades=trades, coverage_start=now - 2 * HOUR)
    runtime = SimpleNamespace(
        candle_cache={("BTCUSDT", "60"): (1, leader), ("ALTUSDT", "15"): (1, yesterday())},
        streams=SimpleNamespace(tapes={"ALTUSDT": live}),
    )
    instrument = SimpleNamespace(symbol="ALTUSDT")
    got = insilico_inputs(runtime, instrument, "60", now, profile=True)
    assert (
        got["leader_bars"] is leader
        and got["tape"] == {"size_conviction": 1}
        and len(got["profile_bars"]) == 96
    )
    assert insilico_inputs(runtime, instrument, "240", now) == dict(
        leader_bars=None, tape={"size_conviction": 1}, profile_bars=None
    )
    # A stand-in runtime with nothing real on it switches every rule off instead of failing.
    assert insilico_inputs(Mock(), instrument, "60", now, profile=True) == dict(
        leader_bars=None, tape={}, profile_bars=None
    )


def test_hour_of_tape_is_read_once_per_five_minutes_not_every_call(monkeypatch):
    trades, now = tape([100 + 0.05 * i for i in range(10)])
    calls = []
    real = insilico.hour_stats
    monkeypatch.setattr(insilico, "hour_stats", lambda *a: calls.append(1) or real(*a))
    memo = {}
    for step in (0, 1_000, 2_000):
        assert insilico.tape_sides(trades, now + step, now - 2 * HOUR, memo) == {"size_conviction": 1}
    assert len(calls) == 1
    later = [
        Trade(
            "X",
            now + 400_000 - 50_000 + i * 4_000,
            0,
            f"l{i}",
            "Buy",
            Decimal(str(100 + 0.05 * i)),
            Decimal(50),
        )
        for i in range(10)
    ]
    insilico.tape_sides(trades + later, now + 400_000, now - 2 * HOUR, memo)
    assert len(calls) == 2  # Stale after five minutes.


def test_trend_qualification_is_remembered_per_exact_bar_sequence(bars, monkeypatch):
    from bybit_flow import features, quality_v211

    quality_v211._QUALIFICATION.clear()
    calls = []
    real = features.candle_features
    monkeypatch.setattr(features, "candle_features", lambda *a: calls.append(1) or real(*a))
    asof = bars[-1].end
    first = quality_v211.trend_qualification(bars, asof)
    counted = len(calls)
    assert counted >= 20
    assert quality_v211.trend_qualification(bars, asof + 60_000) == first  # Same closed bars, later clock.
    assert len(calls) == counted
    first["trending up"] = "changed by a caller"
    assert quality_v211.trend_qualification(bars, asof) != first  # Callers get their own copy.
    quality_v211.trend_qualification(bars[:-1], asof)  # A different sequence is computed afresh.
    assert len(calls) > counted


def test_universe_admits_bitcoin_and_only_what_moves_with_it():
    import random

    rng = random.Random(3)
    moves = [rng.gauss(0, 0.004) for _ in range(200)]
    volumes = [100.0] * 200
    leader = path(moves, volumes)
    levered = path([1.4 * m + rng.gauss(0, 0.001) for m in moves], volumes)
    muted = path([0.4 * m + rng.gauss(0, 0.0005) for m in moves], volumes)
    unrelated = path([rng.gauss(0, 0.01) for _ in moves], volumes)
    admitted, fit = insilico.follows_leader("ALTUSDT", levered, leader, 1.0, 0.6)
    assert admitted and 1.3 < fit[0] < 1.5 and fit[1] > 0.9
    assert (
        insilico.follows_leader("TRXUSDT", muted, leader, 1.0, 0.6)[0] is False
    )  # Correlated, but no leverage.
    assert (
        insilico.follows_leader("PAXGUSDT", unrelated, leader, 1.0, 0.6)[0] is False
    )  # Big moves of its own.
    assert insilico.follows_leader("BTCUSDT", leader, leader, 1.0, 0.6) == (True, None)
    assert insilico.follows_leader("NEWUSDT", levered[-50:], leader, 1.0, 0.6) == (
        False,
        None,
    )  # Too little history.
    assert insilico.follows_leader("ALTUSDT", levered, None, 1.0, 0.6) == (False, None)
    assert insilico.follows_leader("TRXUSDT", muted, leader, 0.3, 0.6)[0] is True  # The floors are settings.


def test_universe_setting_defaults_to_every_market():
    from bybit_flow.config import Settings

    cfg = Settings(_env_file=None)
    assert (cfg.universe, cfg.universe_min_beta, cfg.universe_min_correlation) == ("all", 1.0, 0.6)


async def test_yesterdays_bars_for_gap_fill_are_fetched_once_a_day_and_survive_a_failure():
    from bybit_flow.scanner_discovery import insilico_inputs, remember_profile_day

    day = 20_000 * DAY
    now = day + 9 * HOUR  # After 06:00 UTC the 30-hour scanner history no longer covers yesterday.
    full = [Candle(day - DAY + i * M15, M15, 100.0, 100.5, 99.5, 100.0, 10.0, 1000.0) for i in range(96)]
    calls, fail = [], [True]

    async def candles(symbol, interval, asof, limit=200, start=None):
        calls.append((symbol, interval, asof, limit))
        if fail[0]:
            raise TimeoutError
        return [Candle(day - DAY - M15, M15, 100.0, 100.5, 99.5, 100.0, 10.0, 1000.0), *full]

    async def bounded_rest(awaitable):
        return await awaitable

    short = full[-(120 - 36) :]  # What the scanner's own cache still holds of yesterday at 09:00.
    runtime = SimpleNamespace(
        api=SimpleNamespace(candles=candles),
        bounded_rest=bounded_rest,
        candle_cache={("ALTUSDT", "15"): (1, short)},
        streams=None,
    )
    instrument = SimpleNamespace(symbol="ALTUSDT")
    await remember_profile_day(runtime, "ALTUSDT", now)  # The failed fetch does not raise.
    assert insilico_inputs(runtime, instrument, "60", now, profile=True)["profile_bars"] is short
    fail[0] = False
    await remember_profile_day(runtime, "ALTUSDT", now)
    await remember_profile_day(runtime, "ALTUSDT", now + HOUR)  # Held for the day: no third request.
    assert calls == [("ALTUSDT", "15", day, 96)] * 2
    held = insilico_inputs(runtime, instrument, "60", now, profile=True)["profile_bars"]
    assert held == full and sum(b.interval for b in held) == DAY
    assert insilico.single_print_gap(short, 100.0, now) is None  # Incomplete day: the rule was off.
    # The next day the held bars are stale, so the scanner's own history is used until refetched.
    assert insilico_inputs(runtime, instrument, "60", now + DAY, profile=True)["profile_bars"] is short
    await remember_profile_day(runtime, "OTHERUSDT", now + DAY)
    assert "ALTUSDT" not in runtime._insilico_profile  # Yesterday's entries are dropped.
