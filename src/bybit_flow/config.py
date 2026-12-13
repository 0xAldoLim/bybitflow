from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    market_source: Literal["auto", "binance", "bybit", "okx", "multi"] = "auto"
    macro_news_enabled: bool = True
    macro_news_pre_minutes: int = Field(30, ge=0, le=240)
    macro_news_post_minutes: int = Field(30, ge=0, le=240)
    macro_refresh_minutes: int = Field(15, ge=15, le=1440)
    score_profile_auto_promote: bool = False
    ml_enabled: bool = False
    ml_print_recovery_enabled: bool = True
    ml_filter_research: bool = False
    v8_production_gating: bool = True
    v8_gate_spot_perp: bool = True
    v8_gate_ofi: bool = True
    v8_gate_breadth: bool = True
    v8_gate_anchored: bool = True
    v8_gate_liquidation: bool = True
    v8_gate_volatility: bool = True
    v8_gate_context_ev: bool = True
    validated_alert_tiers: list[Literal["SSS", "SS", "S"]] = Field(default_factory=lambda: ["SSS"])
    ops_webhook: SecretStr = SecretStr("")
    model_config = SettingsConfigDict(env_prefix="FLOW_", env_file=".env", extra="ignore")
    data_dir: Path = Path("data")
    scan_enabled: bool = False
    scan_seconds: int = Field(900, ge=60)
    rest_concurrency: int = Field(3, ge=1, le=5)
    execution_window_seconds: int = Field(900, ge=60, le=900)
    settle_coins: list[Literal["USDT", "USDC"]] = ["USDT"]
    core_watchlist: list[str] = ["BTCUSDT", "ETHUSDT"]
    deep_symbols: int = Field(8, ge=1, le=30)
    stage_a_depth_candidates: int = Field(0, ge=0, le=150)
    horizon_model_min_samples: int = Field(500, ge=30)
    min_age_days: int = Field(30, ge=30)
    min_daily_turnover: float = Field(20_000_000, gt=0)
    max_spread_bps: float = Field(5, gt=0, le=50)
    quote_sample_seconds: int = Field(60, ge=30, le=300)
    spread_min_samples: int = Field(12, ge=12, le=72)
    spread_bucket_seconds: int = Field(300, ge=60, le=300)
    spread_window_minutes: int = Field(360, ge=15, le=360)
    hypothetical_notional: float = Field(1000, gt=0)
    equity: float | None = Field(None, gt=0)
    risk_fraction: float = Field(0.0025, gt=0, le=0.01)
    daily_loss_limit: float = 0.015
    weekly_loss_limit: float = 0.04
    correlated_risk_limit: float = 0.0075
    leverage: float = Field(3, ge=1, le=3)
    maintenance_margin_assumption: float = Field(0.01, gt=0, lt=0.1)
    liquidation_buffer_multiple: float = Field(3, ge=2)
    min_net_rr: float = Field(2, ge=1)
    taker_fee_bps: float = Field(5.5, ge=0)
    slippage_bps: float = Field(2, ge=0)
    funding_reserve_bps: float = Field(3, ge=0)
    book_depth: Literal[50, 200] = 50
    book_stale_ms: int = Field(5000, ge=1000)
    trade_stale_ms: int = Field(15000, ge=1000)
    queue_size: int = Field(10000, ge=100, le=10000)
    queue_byte_limit: int = Field(32_000_000, ge=1_000_000, le=128_000_000)
    tape_max_trades: int = Field(50_000, ge=1000, le=200_000)
    max_storage_gb: float = Field(10, gt=0.1)
    recording_retention_enabled: bool = True
    # False (default): raw recording is best effort and never stops scanning or alerts.
    # True: legacy fail-closed behaviour, where a full disk or slow writer halts the scanner.
    recording_required: bool = False
    ml_two_stage: bool = False
    # Generation-stage snapshots (about 80 KB per candidate) have no reader. Off by default.
    ml_generation_snapshots: bool = False
    horizon_profiles: list[Literal["SHORT_INTRADAY", "CORE_INTRADAY", "SWING", "EXTENDED_SWING"]] = Field(
        default_factory=lambda: ["CORE_INTRADAY", "SHORT_INTRADAY", "SWING", "EXTENDED_SWING"]
    )
    exploration_fraction: float = Field(0.125, ge=0.1, le=0.15)
    post_terminal_enabled: bool = True
    post_terminal_checkpoints: dict[str, list[int]] = Field(default_factory=dict)
    recorder_segment_seconds: int = Field(15, ge=1, le=60)
    recorder_segment_rows: int = Field(10000, ge=100, le=50000)
    raw_retention_days: int = Field(14, ge=1)
    ml_raw_retention_minutes: int = Field(60, ge=15, le=1440)
    rest_requests_per_second: float = Field(3, gt=0, le=10)
    research_alerts: bool = False
    # Lowest Setup Score grade delivered to Discord. Lower grades stay on the
    # dashboard and in research records. "F" restores the old send-everything behaviour.
    min_alert_tier: Literal["SSS", "SS", "S", "A", "B", "C", "D", "E", "F"] = "C"
    # Which grade FLOW_MIN_ALERT_TIER compares: the designed Setup Score, or the
    # grade measured from outcomes of setups like this one (bybit-flow acceptance).
    grade_source: Literal["setup_score", "outcome"] = "setup_score"
    # Lowest outcome grade (measured from replayed outcomes of setups like this one)
    # delivered to Discord, required in addition to FLOW_MIN_ALERT_TIER. It removes the
    # setups measured as worst; it does not make any setup profitable. "F" turns it off.
    min_outcome_grade: Literal["SSS", "SS", "S", "A", "B", "C", "D", "E", "F"] = "D"
    # Cost ceiling on the Setup Score: a setup whose current execution cost is more than
    # this fraction of its risk (distance to the stop) scores at most one tier below C.
    # It limits cost drag; it is not evidence of a profitable rule. 0 turns it off.
    max_cost_risk_fraction: float = Field(0.20, ge=0, le=1)
    # off: ignore the acceptance report. report: show each rule's proven record on
    # the alert. enforce: deliver only rules the acceptance test ACCEPTED.
    acceptance_gate: Literal["off", "report", "enforce"] = "report"
    # Ping on each new setup so Discord notifies you: empty (no ping), everyone, here,
    # user:<id> or role:<id>. Follow-up messages never ping.
    alert_mention: str = ""
    # Dollars you risk per trade. When set, each alert shows the position size that loses
    # this amount at the stop. Arithmetic on the published plan only; 0 leaves it out.
    alert_risk_usd: float = Field(0, ge=0)
    # Short follow-up messages for a delivered setup: when price first trades in the entry
    # zone, and how it ended. Edits to the original card do not notify; these do.
    alert_followups: bool = True
    # With follow-ups on: one message this many minutes before an entered setup's time exit,
    # with the last observed price against the plan. 0 turns it off.
    time_exit_warning_minutes: int = Field(15, ge=0, le=240)
    # One message a week to the monitoring channel: delivered alerts and how they ended.
    weekly_digest: bool = True
    weekly_digest_weekday_utc: int = Field(0, ge=0, le=6)  # 0 is Monday.
    # A message to the monitoring channel when scanning stalls or required feeds go stale,
    # and one when it recovers. One message per episode.
    health_alerts: bool = True
    # One status message a day to the monitoring channel: what was evaluated, sent
    # and held back. If it stops arriving, the system is down.
    daily_status: bool = True
    daily_status_hour_utc: int = Field(0, ge=0, le=23)
    # Rules never delivered to Discord, as HORIZON|family. The default entry was
    # wrong-sided on three independent symbol sets (docs/ACCEPTANCE.md). Blocked
    # setups are still generated, tracked and shown on the dashboard.
    alert_blocked_rules: list[str] = Field(default_factory=lambda: ["CORE_INTRADAY|trend_pullback"])
    # Which markets may be scanned. "btc_beta" (Insilico): Bitcoin plus the symbols that move with it,
    # measured on a week of hourly returns. "all" keeps every market that passes the liquidity checks.
    universe: Literal["all", "btc_beta"] = "all"
    universe_min_beta: float = Field(1.0, ge=0)
    universe_min_correlation: float = Field(0.6, ge=-1, le=1)
    # Keep a compact copy of recorded ticks (trades, liquidations, open interest, order-book
    # depth) under data/ticks before the raw recordings are pruned. Research input only.
    tick_digest: bool = True
    tick_digest_minutes: int = Field(30, ge=5, le=720)
    # The digest stops growing at this size and says so; nothing is deleted.
    tick_digest_max_gb: float = Field(4.0, gt=0)
    # Publish, once a minute, which functions the event loop was busy in (operational_health.loop_profile).
    loop_profile: bool = True
    # Insilico: do not open a position just before a session open. 0 turns it off.
    kill_zone_quiet_minutes: int = Field(60, ge=0, le=240)
    sss_research: bool = False
    research_webhook: SecretStr = SecretStr("")
    monitoring_webhook: SecretStr = SecretStr("")
    admin_token: SecretStr = SecretStr("")
    dashboard_url: str = "http://127.0.0.1:8000"
    cooldown_minutes: int = Field(240, ge=15)
    # Research-only evidence-power measurements; never production or Discord inputs.
    forward_delay_seconds: list[int] = Field(default_factory=lambda: [60, 180, 600])
    forward_power_max_per_hour: int = Field(60, ge=0, le=1000)
    forward_control_max_per_hour: int = Field(20, ge=0, le=500)
    forward_power_max_rows: int = Field(200_000, ge=1000, le=2_000_000)
    forward_attempt_window_hours: int = Field(72, ge=1, le=720)
    forward_stats_bootstrap: int = Field(2000, ge=200, le=20000)
    forward_stats_seed: int = 20221103
    forward_cluster_window_minutes: int = Field(60, ge=1, le=1440)

    @field_validator("equity", mode="before")
    @classmethod
    def empty_equity(cls, value):
        return None if value == "" else value

    @field_validator("forward_delay_seconds")
    @classmethod
    def valid_delays(cls, value):
        if (
            not value
            or len(value) > 6
            or any(not 1 <= d <= 3600 for d in value)
            or len(set(value)) != len(value)
        ):
            raise ValueError("Delays require 1–6 unique values within 1–3600 seconds")
        return sorted(value)

    @field_validator("post_terminal_checkpoints")
    @classmethod
    def valid_checkpoints(cls, value):
        from .horizons import PROFILES

        for profile, minutes in value.items():
            if profile not in PROFILES or not minutes or any(m <= 0 or m > 43200 for m in minutes):
                raise ValueError("Checkpoints require a known horizon and minutes within 1–43200")
            if minutes != sorted(set(minutes)):
                raise ValueError("Checkpoint minutes must be increasing and unique")
        return value

    def public(self):
        return self.model_dump(
            mode="json",
            exclude={
                "research_webhook",
                "monitoring_webhook",
                "admin_token",
                "ops_webhook",
            },
        )
