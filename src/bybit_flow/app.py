import asyncio
import json
import secrets
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlparse

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from . import __version__
from .config import Settings
from .fundamentals import Fact, add_fact
from .models import Signal
from .notifications import embed
from .orderflow import LIQUIDITY_FRAME_LIMIT
from .scanner import Scanner
from .storage import Recorder, Store, now_ms

STATIC = Path(__file__).parent / "static"


def read_report(root, callback):
    """Research reports must not block the live market-data event loop."""
    import sqlite3

    store = Store.__new__(Store)
    store.root = root
    store.db = sqlite3.connect((root / "research.sqlite").resolve().as_uri() + "?mode=ro", uri=True)
    store.db.row_factory = sqlite3.Row
    try:
        return callback(store)
    finally:
        store.close()


class Position(BaseModel):
    symbol: str = Field(pattern=r"^[A-Z0-9]{2,30}$")
    risk_fraction: float = Field(ge=0, le=1)


class Portfolio(BaseModel):
    positions: list[Position] = Field(default_factory=list, max_length=100)
    daily_loss_fraction: float = Field(0, ge=0, le=1)
    weekly_loss_fraction: float = Field(0, ge=0, le=1)


class JournalEntry(BaseModel):
    signal_id: str | None = Field(None, max_length=40)
    note: str = Field(min_length=1, max_length=2000)
    hypothetical_net_r: float | None = Field(None, ge=-100, le=100)
    resolve: bool = False


def create_app(settings=None):
    settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(app):
        store = Store(settings.data_dir)
        store.snapshot_generation = settings.ml_generation_snapshots
        store.put("ml_outcomes_protect_raw", bool(settings.ml_enabled))
        from .lifecycle import retire_tradingview

        store.put("tradingview_retirement", dict(at_ms=now_ms(), retired=retire_tradingview(store)))
        store.put("post_terminal_checkpoints", settings.post_terminal_checkpoints)
        from .forward_evidence import initialize as initialize_forward
        from .provenance import record as record_deployment

        initialize_forward(store, now_ms())
        from .forward_power import initialize as initialize_power

        initialize_power(store, now_ms(), settings)
        record_deployment(store, settings, now_ms())
        recorder = Recorder(store, settings)
        scanner = Scanner(settings, store, recorder)
        app.state.store, app.state.recorder, app.state.scanner = store, recorder, scanner
        store.enable_runtime()
        task = asyncio.create_task(recorder.run())
        scanner.start()
        yield
        await scanner.stop()
        recorder.running = False
        await task
        await store.stop_runtime()
        store.close()

    app = FastAPI(
        title="Bybit Flow · Research", version=__version__, lifespan=lifespan, docs_url=None, redoc_url=None
    )

    import sqlite3

    @app.exception_handler(sqlite3.OperationalError)
    async def database_busy(request, exc):
        from .db_runtime import busy

        if busy(exc):
            return JSONResponse(
                {"detail": "Database busy; write not acknowledged. Retry after contention clears."},
                503,
                headers={"Retry-After": "1"},
            )
        raise exc

    @app.middleware("http")
    async def access(request: Request, call_next):
        token = settings.admin_token.get_secret_value()
        host = request.headers.get("host", "").split(":")[0]
        if token:
            import base64

            auth = request.headers.get("authorization", "")
            try:
                user, password = (
                    base64.b64decode(auth.removeprefix("Basic "), validate=True).decode().split(":", 1)
                )
            except Exception:
                user, password = "", ""
            if not secrets.compare_digest(user, "research") or not secrets.compare_digest(password, token):
                return JSONResponse(
                    {"detail": "Authentication required"},
                    401,
                    headers={"WWW-Authenticate": 'Basic realm="Bybit Flow"'},
                )
        elif request.client.host not in {"127.0.0.1", "::1", "testclient"} or host not in {
            "127.0.0.1",
            "localhost",
            "testserver",
        }:
            return JSONResponse({"detail": "Remote dashboard requires FLOW_ADMIN_TOKEN"}, 403)
        if request.method not in {"GET", "HEAD"}:
            origin = request.headers.get("origin")
            if origin and urlparse(origin).netloc != request.headers.get("host"):
                return JSONResponse({"detail": "Cross-origin writes forbidden"}, 403)
            if request.headers.get("sec-fetch-site") == "cross-site":
                return JSONResponse({"detail": "Cross-site writes forbidden"}, 403)
        response = await call_next(request)
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'"
        )
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.get("/")
    async def index():
        return FileResponse(STATIC / "index.html")

    @app.get("/api/ml")
    async def ml_research(request: Request):
        from .ml.operator_readiness import project
        from .ml.registry import Registry

        result = await asyncio.to_thread(
            read_report, settings.data_dir, lambda store: Registry(store).cached_summary(settings.ml_enabled)
        )
        return result | dict(readiness_stages=project(result))

    @app.get("/api/funnel")
    async def funnel_view(request: Request):
        from .funnel import status

        return status(request.app.state.store, configured=bool(settings.research_webhook.get_secret_value()))

    @app.get("/api/delivery")
    async def delivery_view(request: Request):
        from .discord_health import transport_health
        from .identity import delivery_status

        store = request.app.state.store
        return delivery_status(store) | dict(transport_health=transport_health(store, settings))

    @app.get("/api/horizons")
    async def horizon_research(request: Request):
        from dataclasses import asdict

        from .horizons import PROFILES, session_context
        from .observations import metrics

        def report(store):
            return dict(
                profiles={k: asdict(v) for k, v in PROFILES.items()},
                session=session_context(now_ms()),
                observations=dict(
                    store.db.execute("SELECT status,count(*) FROM observations GROUP BY status")
                ),
                score_buckets=metrics(store),
                storage=store.get("storage_status", {}),
                selection=store.get("deep_selection", {}),
            )

        return await asyncio.to_thread(read_report, settings.data_dir, report)

    @app.get("/api/observations/{signal_id}")
    async def observation(signal_id: str, request: Request):
        row = request.app.state.store.db.execute(
            "SELECT payload FROM observations WHERE signal_id=?", (signal_id,)
        ).fetchone()
        return json.loads(row[0]) if row else {"status": "No post-terminal observation"}

    @app.get("/api/exchanges")
    async def exchange_health(request: Request):
        from .exchanges import VENUES

        store, scanner = request.app.state.store, request.app.state.scanner
        return {
            "configured": settings.market_source,
            "active": scanner.exchange,
            "source_ready": scanner.source_ready,
            "transition": store.get("active_exchange"),
            "probes": [store.get("probe:" + n, {"exchange": n, "status": "NOT_TESTED"}) for n in VENUES],
        }

    @app.get("/api/orderflow/{symbol}")
    async def orderflow_view(symbol: str, request: Request):
        from .flow_views import profiles

        scanner = request.app.state.scanner
        tape, context = scanner.streams.tapes.get(symbol), scanner.context.get(symbol)
        if not tape or not context:
            return {"available": False, "reason": "No selected live tape and closed-candle context"}
        from .features import candle_features

        now = now_ms()
        return {
            "exchange": scanner.exchange,
            "profiles": profiles(
                tape,
                context["instrument"].tick,
                candle_features(context["m15"], now)["atr"],
                now,
                scanner.exchange,
            ),
            "tape": [
                dict(event_ms=t.event_ms, side=t.side, price=str(t.price), size=str(t.size))
                for t in list(tape.trades)[-50:]
            ],
            "coverage_start": tape.coverage_start,
        }

    @app.get("/api/liquidity/{symbol}")
    async def liquidity_frames(symbol: str, request: Request):
        scanner = request.app.state.scanner
        return {
            "exchange": scanner.exchange,
            "symbol": symbol,
            "frames": list(scanner.streams.frames.get(symbol, []))[-LIQUIDITY_FRAME_LIMIT:],
            "methodology": "5-second observed depth samples, not every update or hidden liquidity",
        }

    @app.get("/assets/{name}")
    async def asset(name: str):
        if name not in {"app.js", "style.css"}:
            raise HTTPException(404)
        return FileResponse(STATIC / name)

    @app.get("/healthz")
    async def health(request: Request):
        from .operator_health import runtime_health_stale

        rec, scanner = request.app.state.recorder, request.app.state.scanner
        stale = runtime_health_stale(settings, request.app.state.store, now_ms())
        status = 200 if rec.healthy and scanner.status["state"] != "error" and not stale else 503
        return JSONResponse(
            {
                "ok": status == 200,
                "scanner": scanner.status,
                "recording": rec.healthy,
                "runtime_health_stale": stale,
                "alerts_only": True,
            },
            status,
        )

    @app.get("/api/forward")
    async def forward_report():
        from .forward_evidence import report

        return await asyncio.to_thread(
            read_report, settings.data_dir, lambda reader: report(reader, now_ms())
        )

    @app.get("/api/scorecard")
    async def scorecard_report(days: int = Query(30, ge=1, le=365)):
        from .scorecard import scorecard

        since = now_ms() - days * 86_400_000
        result = await asyncio.to_thread(
            read_report, settings.data_dir, lambda reader: scorecard(reader, since)
        )
        return result | dict(days=days)

    @app.get("/api/ticks")
    async def tick_dataset():
        """Stored progress toward the tick rules' re-run point; display only. None: not measured yet."""
        from .capacity import TICK_DIGEST_KEY, TICK_PROGRESS_KEY
        from .tick_progress import RERUN_DAYS, RERUN_SYMBOL_HOURS

        def read(reader):
            digest, progress = reader.get(TICK_DIGEST_KEY), reader.get(TICK_PROGRESS_KEY)
            return dict(
                targets=dict(symbol_hours=RERUN_SYMBOL_HOURS, days=RERUN_DAYS),
                progress=progress if isinstance(progress, dict) else None,
                digest=dict(
                    state=digest.get("state"),
                    at_ms=digest.get("at_ms"),
                    # Source check of recorded segments, when the stored run reported it.
                    **{
                        k: digest[k]
                        for k in (
                            "verified_total",
                            "checksum_mismatch_total",
                            "last_checksum_mismatch_ms",
                            "unverified_total",
                        )
                        if k in digest
                    },
                )
                if isinstance(digest, dict)
                else None,
                at_ms=now_ms(),
            )

        return await asyncio.to_thread(read_report, settings.data_dir, read)

    @app.get("/api/operations")
    async def operations_report():
        from .operational import samples, storage_outlook
        from .provenance import status
        from .recovery_status import project

        return await asyncio.to_thread(
            read_report,
            settings.data_dir,
            lambda reader: dict(
                provenance=status(reader, settings),
                recovery=project(reader, now_ms()),
                operations=reader.get("operational_health", {}),
                time_series=samples(reader),
                storage_growth=reader.get("storage_forecast", {}),
                storage_outlook=storage_outlook(reader, now_ms(), settings.max_storage_gb * 1e9),
                cleanup_reconciliation=reader.get("cleanup_reconciliation", {}),
                cleanup_recovery=reader.get("cleanup_recovery_latest", {}),
                raw_retirement=reader.get("raw_retirement_state_v1", {}),
                capacity=reader.get("capacity_health", {}),
            ),
        )

    @app.get("/api/overview")
    async def overview(request: Request):
        from .operator_health import warnings
        from .thesis_health import summary as health_summary

        store, rec, scanner = request.app.state.store, request.app.state.recorder, request.app.state.scanner
        signals = await asyncio.to_thread(
            read_report, settings.data_dir, lambda reader: reader.signal_summaries()
        )
        from .decision_view import current_quotes
        from .decision_view import overview as decisions
        from .decision_view import rows as decision_rows

        active_rows = await asyncio.to_thread(read_report, settings.data_dir, decision_rows)
        from .operational import storage_outlook
        from .operational import warnings as operational_warnings

        operator = warnings(settings, store, scanner, rec, now_ms())
        outlook = storage_outlook(store, now_ms(), settings.max_storage_gb * 1e9)
        priorities = operational_warnings(store, now_ms(), outlook)
        if any(w["code"] == "STORAGE_INCIDENT" for w in operator):
            priorities = [w for w in priorities if w["code"] != "STORAGE_EXHAUSTION_FORECAST"]
        return dict(
            decisions=decisions(active_rows, now_ms(), current_quotes(scanner, active_rows, now_ms())),
            operator_priorities=priorities,
            storage_growth=store.get("storage_forecast", {}),
            storage_outlook=outlook,
            warnings=operator + priorities,
            scanner=scanner.status,
            exchange=scanner.exchange,
            watchlist=store.get("watchlist", []),
            signals=signals,
            health=dict(
                recorder=rec.healthy,
                recorder_reason=rec.reason,
                recorder_metrics=rec.metrics(),
                thesis_health=health_summary(store),
                macro=store.get("macro_health", {}),
                queued=rec.queue.qsize(),
                records_written=rec.written,
                disk_bytes=rec.disk_bytes,
                streams=store.get("stream_health", {"connected": False}),
                gap=store.get("recorder_gap"),
                quotes=store.get("quote_health"),
            ),
            qualification="Research alerts; model qualification evaluated per signal",
            horizons=store.get("horizon_counts", {}),
            storage=store.get("storage_status", {}),
            market_insights=dict(
                breadth=store.get("v8_breadth", {}),
                volatility={
                    symbol: row.get("volatility", {}).get("state", "INSUFFICIENT")
                    for symbol, row in scanner.v8_cache.items()
                },
                liquidation={
                    symbol: row.get("liquidation", {}).get("state", "UNAVAILABLE")
                    for symbol, row in scanner.v8_cache.items()
                },
                spot_perp={
                    symbol: row.get("spot_perp", {}).get("state", "UNAVAILABLE")
                    for symbol, row in scanner.v8_cache.items()
                },
                context_ev={
                    key: value
                    for key, value in store.get("v8_context_ev:" + scanner.exchange, {}).items()
                    if key != "groups"
                },
                context_ev_production={
                    key: value
                    for key, value in store.get("v8_context_ev_production:" + scanner.exchange, {}).items()
                    if key != "groups"
                },
                opportunity_priority={
                    row["id"]: row.get("evidence", {}).get("opportunity_priority", {})
                    for row in store.active_signals()[:30]
                },
            ),
            scanner_performance=store.get("scanner_performance", {}),
            trade_quality=store.get("trade_quality_summary", {}),
            at_ms=now_ms(),
        )

    @app.get("/api/markets/{symbol}")
    async def market(symbol: str, request: Request):
        store, streams = request.app.state.store, request.app.state.scanner.streams
        data = store.get("market:" + symbol)
        if data is None:
            raise HTTPException(404, "No collected data for this symbol")
        if data.get("exchange", "bybit") != request.app.state.scanner.exchange:
            data["book"], data["book_fresh"] = (
                {"available": False, "reason": "stored market context is from a previous source"},
                False,
            )
            return data
        book = streams.books.get(symbol)
        data["book"] = book.features(now_ms()) if book else {"available": False}
        data["book_fresh"] = book.fresh(now_ms(), settings.book_stale_ms) if book else False
        return data

    @app.get("/api/signals/{ident}")
    async def detail(ident: str, request: Request):
        r = request.app.state.store.db.execute("SELECT payload FROM signals WHERE id=?", (ident,)).fetchone()
        if not r:
            raise HTTPException(404, "Unknown signal")
        signal = Signal.model_validate_json(r[0])
        result = {"signal": signal, "discord_preview": embed(signal, settings.dashboard_url)}
        if signal.evidence.get("production_policies", {}).get("trade_quality") == "trade-validity-v22":
            rows = request.app.state.store.db.execute(
                "SELECT payload FROM setup_path_labels WHERE signal_id IN (?,?)", (ident, ident + ":delivery")
            ).fetchall()
            result["setup_exit_research"] = (
                [json.loads(row[0]) for row in rows] if rows else dict(state="PENDING", research_only=True)
            )
        return result

    @app.get("/api/settings")
    async def config():
        return settings.public() | {
            "discord_configured": bool(settings.research_webhook.get_secret_value()),
            "research_discord_configured": bool(settings.research_webhook.get_secret_value()),
            "monitoring_discord_configured": bool(settings.monitoring_webhook.get_secret_value()),
            "editing": "Change environment configuration and restart; secrets never returned",
        }

    @app.get("/api/journal")
    async def journal(request: Request):
        return request.app.state.store.rows("journal")

    @app.post("/api/journal")
    async def journal_add(entry: JournalEntry, request: Request):
        store = request.app.state.store
        signal = None
        if entry.signal_id:
            row = store.db.execute("SELECT payload FROM signals WHERE id=?", (entry.signal_id,)).fetchone()
            if not row:
                raise HTTPException(404, "Unknown signal")
            signal = Signal.model_validate_json(row[0])
        if entry.resolve and (signal is None or signal.state != "ALERTED"):
            raise HTTPException(409, "Only an alerted signal can be manually resolved")
        payload = entry.model_dump() | {
            "at_ms": now_ms(),
            "source": "manual paper journal; not verified execution",
        }
        with store.db:
            store.db.execute(
                "INSERT INTO journal(at_ms,payload) VALUES(?,?)", (payload["at_ms"], json.dumps(payload))
            )
        if entry.resolve:
            signal.state = "RESOLVED"
            store.signal(signal, "manual paper outcome")
        return payload

    @app.get("/api/portfolio")
    async def portfolio_get(request: Request):
        return request.app.state.store.get("portfolio")

    @app.post("/api/portfolio")
    async def portfolio_put(portfolio: Portfolio, request: Request):
        payload = portfolio.model_dump() | {"at_ms": now_ms()}
        request.app.state.store.put("portfolio", payload)
        return payload

    @app.post("/api/facts")
    async def facts_put(fact: Fact, request: Request):
        try:
            add_fact(request.app.state.store, fact, now_ms())
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        return {"stored": True, "scoring": "context only; no automatic authoritative quality score"}

    @app.get("/api/research")
    async def research(request: Request):
        store = request.app.state.store
        return dict(
            experiments=store.rows("experiments"),
            segments=store.rows("segments", 50),
            facts=store.rows("facts"),
            qualification="Uncalibrated",
        )

    return app


app = create_app()
