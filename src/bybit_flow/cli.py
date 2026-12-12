import argparse
import asyncio
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .config import Settings
from .storage import Recorder, Store, now_ms


def main():
    parser = argparse.ArgumentParser(description="Bybit Flow: public data and paper research; no execution")
    sub = parser.add_subparsers(dest="command", required=True)
    serve = sub.add_parser("serve")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)
    sub.add_parser("scan-once")
    sub.add_parser(
        "v8-effectiveness", help="Research-only outcomes of blocked vs comparable passed V8 decisions"
    )
    accept = sub.add_parser(
        "acceptance", help="Replay the entry rules on public candles and state which are proven profitable"
    )
    accept.add_argument("operation", choices=["run", "status", "replicate"])
    accept.add_argument("--output", type=Path, default=None, help="replicate: write the report here")
    accept.add_argument(
        "--universe", choices=["replication", "midcap"], default="replication", help="replicate: symbol set"
    )
    accept.add_argument("--families", default=None, help="replicate: comma-separated setup families")
    accept.add_argument(
        "--extra-rules", type=int, default=0, help="replicate: rules declared since the shipped report"
    )
    accept.add_argument("--horizons", default=None, help="Comma-separated subset to replay")
    accept.add_argument("--symbols", default=None, help="Comma-separated; default is 12 liquid perpetuals")
    accept.add_argument("--candles", type=Path, default=Path("analysis/backtest/candles"))
    accept.add_argument("--workers", type=int, default=None)
    accept.add_argument("--rows", type=Path, default=None, help="Reuse or save the replayed candidate rows")
    card = sub.add_parser(
        "scorecard", help="Outcomes of alerts actually delivered, by grade; observed prices, not fills"
    )
    card.add_argument("--days", type=int, default=0, help="Only alerts created in the last N days")
    card.add_argument("--json", action="store_true")
    signals = sub.add_parser("signals", help="Signal pipeline counters and delivery diagnostics")
    signals.add_argument("operation", choices=["status"])
    sub.add_parser("version", help="Product version, immutable cutover and v20 readiness")
    doctor = sub.add_parser("doctor", help="Public connectivity and local operational diagnostics")
    doctor.add_argument("--json", action="store_true")
    doctor.add_argument(
        "--no-network", action="store_true", help="Use cached exchange checks; no network requests"
    )
    review = sub.add_parser(
        "policy-review", help="Record a manual policy research review; no production authority"
    )
    review.add_argument("record", type=Path)
    prereg = sub.add_parser(
        "policy-preregister",
        help="Store an immutable, hashed research pre-registration; no production authority",
    )
    prereg.add_argument("record", type=Path)
    sub.add_parser("forward-report", help="Prospective policy observations; never account performance")
    market = sub.add_parser("test-market", help="Genuine public REST and trade WebSocket smoke test")
    market.add_argument("--exchange", choices=["binance", "bybit", "okx"])
    sub.add_parser("test-discord", help="Send a connection test, never a trade signal")
    sub.add_parser("test-signal", help="Send an explicitly labeled synthetic pipeline test; no ML records")
    storage = sub.add_parser("storage", help="Managed evidence budget")
    storage.add_argument(
        "operation", choices=["status", "cleanup", "compact", "retire-unused", "slim", "rebuild"]
    )
    storage.add_argument("--output", type=Path, help="rebuild: path of the new compact database copy")
    storage.add_argument("--dry-run", action="store_true")
    storage.add_argument(
        "--force",
        action="store_true",
        help="Plan/release eligible raw even below the pressure threshold; all protections still apply",
    )
    candles = sub.add_parser("download-candles")
    candles.add_argument("symbol")
    candles.add_argument("--exchange", choices=["binance", "bybit", "okx"], default="binance")
    candles.add_argument("--interval", choices=["15", "60", "240", "D"], default="60")
    candles.add_argument("--days", type=int, default=90)
    archive = sub.add_parser("download-trades")
    archive.add_argument("symbol")
    archive.add_argument("day", help="UTC YYYY-MM-DD; download an actual official daily archive")
    archive.add_argument("--exchange", choices=["bybit", "binance"], default="bybit")
    agg = sub.add_parser("aggregate-trades")
    agg.add_argument("path", type=Path)
    agg.add_argument("--minutes", type=int, default=60)
    replay = sub.add_parser("replay")
    replay.add_argument("paths", nargs="+", type=Path)
    research = sub.add_parser("research")
    research.add_argument("candles", type=Path)
    research.add_argument("--days", type=int, default=30)
    research.add_argument("--source", choices=["binance", "bybit", "okx"])
    research.add_argument("--horizon", choices=["SHORT_INTRADAY", "CORE_INTRADAY", "SWING", "EXTENDED_SWING"])
    research.add_argument("--family")
    research.add_argument("--json", action="store_true")
    backup = sub.add_parser("backup")
    backup.add_argument("target", type=Path)
    fills = sub.add_parser(
        "review-fills", help="Review reported linear-contract fills without changing ML labels"
    )
    fills.add_argument("csv", type=Path)
    sub.add_parser("retention-plan")
    sub.add_parser("sample-alert")
    ml = sub.add_parser("ml", help="Offline supervised research; use ml --help")
    ml.add_argument("arguments", nargs=argparse.REMAINDER)
    ticks = sub.add_parser(
        "ticks", help="Research minute tables from the tick digest; reads part files only, no database"
    )
    ticks.add_argument("operation", choices=["status", "features"])
    ticks.add_argument("--dir", type=Path, default=None, help="Digest directory; default <data_dir>/ticks")
    ticks.add_argument("--symbol", help="features: symbol, e.g. BTCUSDT")
    ticks.add_argument("--out", type=Path, help="features: output .npz file")
    args = parser.parse_args()
    if args.command == "review-fills":
        from .fill_review import review

        print(json.dumps(review(args.csv), indent=2))
        return
    if args.command == "ticks":  # Reads part files only; settings only for the default directory.
        from . import tick_features

        directory = args.dir or Settings().data_dir / "ticks"
        if not directory.is_dir():
            parser.error(f"tick digest directory {directory} does not exist")
        if not tick_features.part_files(directory):
            parser.error(f"tick digest directory {directory} holds no part-*.npz files")
        if args.operation == "status":
            print(tick_features.render_status(tick_features.status(directory)))
            return
        if not args.symbol or not args.out:
            parser.error("ticks features requires --symbol and --out")
        try:
            meta = tick_features.write_features(directory, args.symbol.upper(), args.out)
        except tick_features.NoTable as exc:
            parser.error(str(exc))
        print(json.dumps(meta, indent=2))
        return
    settings = Settings()
    from .observability import configure_logging

    configure_logging()
    if args.command == "serve":
        if args.host not in {"127.0.0.1", "localhost", "::1"} and not settings.admin_token.get_secret_value():
            parser.error("Binding remotely requires FLOW_ADMIN_TOKEN")
        import uvicorn

        uvicorn.run("bybit_flow.app:app", host=args.host, port=args.port, workers=1, access_log=False)
        return
    if args.command == "storage" and args.operation == "retire-unused" and args.dry_run:
        from .raw_retirement import dry_run

        print(json.dumps(dry_run(settings.data_dir, settings), indent=2))
        return
    if args.command == "acceptance":
        from . import acceptance

        cost = 2 * settings.taker_fee_bps + 2 * settings.slippage_bps
        if args.operation == "replicate":
            # Same rules, fresh symbols. Prints a report; never changes the shipped verdicts.
            shipped = acceptance._load(acceptance.REPORT_FILE) or {}
            midcap = args.universe == "midcap"
            taker_side = None
            if midcap:  # Wider spreads: the declared slippage replaces the default on every side.
                taker_side = settings.taker_fee_bps + acceptance.MIDCAP_SLIPPAGE_BPS
                cost = 2 * taker_side
            if args.rows and args.rows.exists():
                rows, errors = json.loads(args.rows.read_text()), 0
            else:
                default = acceptance.MIDCAP_SYMBOLS if midcap else acceptance.REPLICATION_SYMBOLS
                symbols = (args.symbols or default).split(",")
                horizons = tuple((args.horizons or ("SWING,CORE_INTRADAY" if midcap else "SWING")).split(","))
                families = tuple(args.families.split(",")) if args.families else None
                rows, errors = acceptance.run(
                    symbols, args.candles, args.workers, horizons, taker_side=taker_side, families=families
                )
                if args.rows:
                    args.rows.write_text(json.dumps(rows))
            tried = (shipped.get("rules_tried") or 0) + args.extra_rules
            report = acceptance.evaluate(rows, cost, errors, tried=tried)
            if args.output:
                args.output.write_text(json.dumps(report, indent=1))
            print(acceptance.render(report))
            return
        if args.operation == "run":
            if args.rows and args.rows.exists():
                rows, errors = json.loads(args.rows.read_text()), 0
            else:
                symbols = (args.symbols or acceptance.DEFAULT_SYMBOLS).split(",")
                horizons = tuple((args.horizons or ",".join(acceptance.HORIZONS)).split(","))
                rows, errors = acceptance.run(symbols, args.candles, args.workers, horizons)
                if args.rows:
                    args.rows.write_text(json.dumps(rows))
            names = sorted(p.stem for p in args.candles.glob("*.json") if not p.stem.startswith("_"))
            acceptance.download_funding(names, args.candles)
            rows += acceptance.all_baselines(args.candles)
            acceptance.REPORT_FILE.write_text(json.dumps(acceptance.evaluate(rows, cost, errors), indent=1))
            acceptance.MODEL_FILE.write_text(json.dumps(acceptance.fit_grades(rows, cost), indent=1))
        report = acceptance._load(acceptance.REPORT_FILE)
        if not report:
            parser.error("No acceptance report yet; run 'bybit-flow acceptance run'")
        print(acceptance.render(report, acceptance._load(acceptance.MODEL_FILE)))
        return
    if args.command == "storage" and args.operation == "rebuild":
        from .slim import rebuild

        if not args.output:
            parser.error("storage rebuild requires --output")
        print(json.dumps(rebuild(settings.data_dir / "research.sqlite", args.output), indent=2))
        return
    store = Store(settings.data_dir)
    store.snapshot_generation = settings.ml_generation_snapshots
    try:
        if args.command == "storage" and args.operation == "slim":
            from .slim import slim

            print(json.dumps(slim(store, dry_run=args.dry_run), indent=2))
        elif args.command == "research" and str(args.candles) == "trade-quality":
            from .trade_quality import audit

            if not 1 <= args.days <= 365:
                parser.error("--days must be between 1 and 365")
            result = audit(
                store, now_ms(), days=args.days, source=args.source, horizon=args.horizon, family=args.family
            )
            if args.json:
                print(json.dumps(result, indent=2))
            else:
                for title, key in (
                    ("OVERALL", "overall"),
                    ("COHORTS BY HORIZON / FAMILY / REGIME / SCORE / EVIDENCE / FAILURE", "cohorts"),
                    ("FILTER COUNTERFACTUALS", "filter_counterfactuals"),
                    ("ENTRY / STRUCTURE / POLICY RESEARCH COHORTS", "research_cohorts"),
                    ("FAILURE TAXONOMY STATUS", "failure_taxonomy"),
                    ("MODELED EXECUTION STRESS", "execution_stress"),
                    ("DATA QUALITY", "data_quality"),
                ):
                    print(title)
                    print(json.dumps(result[key], indent=2))
        elif args.command == "v8-effectiveness":
            from .v8_gating import effectiveness

            print(json.dumps(effectiveness(store, now_ms()), indent=2))
        elif args.command == "version":
            from .provenance import status as provenance_status
            from .v2 import status

            print(json.dumps(status(store) | {"deployment": provenance_status(store, settings)}, indent=2))
        elif args.command == "policy-review":
            from .forward_evidence import record_promotion
            from .forward_power import preregistration_status

            review_record = json.loads(args.record.read_text(encoding="utf-8"))
            print(
                json.dumps(
                    {
                        "review_id": record_promotion(store, review_record, now_ms()),
                        "preregistration": preregistration_status(store, review_record),
                        "production_changed": False,
                    }
                )
            )
        elif args.command == "policy-preregister":
            from .forward_power import preregister

            print(
                json.dumps(preregister(store, json.loads(args.record.read_text(encoding="utf-8")), now_ms()))
            )
        elif args.command == "scorecard":
            from .scorecard import render, scorecard

            result = scorecard(store, now_ms() - args.days * 86_400_000 if args.days else 0)
            print(json.dumps(result, indent=2) if args.json else render(result))
        elif args.command == "forward-report":
            from .forward_evidence import report

            print(json.dumps(report(store, now_ms()), indent=2))
        elif args.command == "signals":
            from .funnel import status
            from .v2 import status as product_status
            from .v8_gating import status as v8_status

            print(
                json.dumps(
                    status(store, configured=bool(settings.research_webhook.get_secret_value()))
                    | {
                        "v8_production_gate": v8_status(store, now_ms()),
                        "product": product_status(store),
                        "trade_quality": store.get("trade_quality_summary", {}),
                    },
                    indent=2,
                )
            )
        elif args.command == "test-signal":
            from .synthetic import test_signal

            print(json.dumps(asyncio.run(test_signal(settings, store)), indent=2))
        elif args.command == "storage":
            from .packing import compact
            from .raw_retirement import run as retire_unused
            from .retention import prune_recordings, storage_status

            result = (
                storage_status(store, settings)
                if args.operation == "status"
                else compact(store, dry_run=args.dry_run)
                if args.operation == "compact"
                else retire_unused(store, settings)
                if args.operation == "retire-unused"
                else prune_recordings(store, settings, dry_run=args.dry_run, force=args.force)
            )
            print(json.dumps(result, indent=2))
        elif args.command in {"doctor", "test-market", "test-discord"}:
            asyncio.run(diagnostic_command(args, settings, store))
        elif args.command == "ml":
            from .ml.cli import run

            run(args.arguments, settings, store)
        elif args.command == "backup":
            store.backup(args.target)
            print(args.target)
        elif args.command == "retention-plan":
            cutoff = now_ms() - settings.raw_retention_days * 86_400_000
            plan = [r for r in store.rows("segments", 100000) if r["collected_ms"] < cutoff]
            print(
                json.dumps(
                    {
                        "action": "report only; archive verified segments before manual removal",
                        "segments": plan,
                    },
                    indent=2,
                )
            )
        elif args.command == "sample-alert":
            from .models import Signal
            from .notifications import embed

            sample = Signal(
                id="SYNTHETIC-FORMAT-ONLY",
                symbol="EXAMPLEUSDT",
                direction="LONG",
                family="liquidity_sweep",
                created_ms=0,
                expires_ms=3_600_000,
                regime="range",
                entry=100,
                zone=(99, 101),
                stop=95,
                tp1=115,
                tp2=120,
                invalidation="Illustrative stop breach",
                reason="Synthetic formatting example; not market data",
            )
            print(json.dumps(embed(sample, settings.dashboard_url), indent=2))
        elif args.command == "aggregate-trades":
            from .history import aggregate_trades

            if args.minutes <= 0:
                parser.error("minutes must be positive")
            rows = aggregate_trades(args.path, args.minutes)
            path = args.path.with_suffix(f".{args.minutes}m.parquet")
            if path.exists():
                parser.error("Output exists")
            pq.write_table(pa.Table.from_pylist(rows), path, compression="zstd")
            print(path)
        elif args.command == "research":
            from .models import Candle
            from .research import research_run, save_experiment

            bars = [Candle(**r) for r in pq.read_table(args.candles).to_pylist()]
            result = research_run(bars, settings)
            print(save_experiment(store, "OHLCV baseline", settings.public(), result, [args.candles]))
        elif args.command == "replay":
            from .replay import replay, segment_rows
            from .research import save_experiment

            result = replay(segment_rows(args.paths), settings)
            print(save_experiment(store, "recorded-event replay", settings.public(), result, args.paths))
        else:
            asyncio.run(network_command(args, settings, store))
    finally:
        store.close()


async def diagnostic_command(args, settings, store):
    from .diagnostics import discord_test, doctor, human_report
    from .exchanges import VENUES, market_probe

    if args.command == "doctor":
        report = await doctor(settings, store, network=not args.no_network)
        print(json.dumps(report, indent=2) if args.json else human_report(report))
    elif args.command == "test-discord":
        result = await discord_test(settings, store)
        print(json.dumps(result, indent=2))
        if result["status"] != "sent":
            raise SystemExit(1)
    else:
        names = (
            (args.exchange,)
            if args.exchange
            else (VENUES if settings.market_source in {"auto", "multi"} else (settings.market_source,))
        )
        reports = await asyncio.gather(*(market_probe(n, settings) for n in names))
        for report in reports:
            store.put("probe:" + report["exchange"], report)
        print(json.dumps(reports, indent=2))
        if not any(r["status"] == "HEALTHY" for r in reports):
            raise SystemExit(1)


async def network_command(args, settings, store):
    if args.command == "download-trades":
        from .history import download_binance_trades, download_trades

        download = download_binance_trades if args.exchange == "binance" else download_trades

        print(json.dumps(await download(args.symbol, args.day, settings.data_dir / "archives"), indent=2))
        return
    from .exchanges import VenueAPI
    from .ingestion import candle_records
    from .scanner import Scanner

    recorder = Recorder(store, settings)
    writer = asyncio.create_task(recorder.run())
    api = VenueAPI(getattr(args, "exchange", "bybit"), settings, recorder)
    try:
        if args.command == "scan-once":
            scanner = Scanner(settings, store, recorder)
            try:
                print(json.dumps(await scanner.scan_once(), indent=2))
            finally:
                await scanner.stop()
        elif args.command == "download-candles":
            if not 1 <= args.days <= 3650:
                raise ValueError("days must be between 1 and 3650")
            asof = int((await api.get("time"))["time"])
            minutes = 1440 if args.interval == "D" else int(args.interval)
            rows = await api.candles(
                args.symbol,
                args.interval,
                asof,
                limit=args.days * 1440 // minutes,
                start=asof - args.days * 86_400_000,
            )
            if not rows:
                raise ValueError("No actual candles returned")
            path = settings.data_dir / f"{api.name}-{args.symbol}-{args.interval}-{asof}.parquet"
            pq.write_table(pa.Table.from_pylist(candle_records(rows)), path, compression="zstd")
            print(path)
    finally:
        await api.close()
        recorder.running = False
        await writer


if __name__ == "__main__":
    main()
