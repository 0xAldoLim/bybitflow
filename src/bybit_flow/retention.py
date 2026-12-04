"""Bound raw recordings while retaining immutable ML and segment audit records."""

import hashlib
import json
import zipfile
from pathlib import Path

from .storage import directory_bytes, now_ms


def replayable_boundary(store, oldest=True):
    """Find a verified retained segment, skipping tombstones and damaged evidence."""
    from .packing import manifest_for, raw_bytes

    field = "min_event_ms" if oldest else "max_event_ms"
    manifests = {}
    for path in (store.root / "segments").glob("*.jsonl.gz"):
        ident = path.name.removesuffix(".jsonl.gz")
        row = store.db.execute(
            "SELECT payload FROM segments WHERE id=? AND NOT EXISTS "
            "(SELECT 1 FROM kv WHERE key='pruned_segment:'||segments.id)",
            (ident,),
        ).fetchone()
        if row:
            manifests[ident] = json.loads(row[0])
    for archive in (store.root / "packs").glob("*.zip"):
        for ident, payload in store.db.execute(
            "SELECT s.id,s.payload FROM segment_packs p JOIN segments s ON s.id=p.segment_id "
            "WHERE p.archive=? AND NOT EXISTS "
            "(SELECT 1 FROM kv WHERE key='pruned_segment:'||s.id)",
            (str(archive),),
        ):
            manifests[ident] = json.loads(payload)
    for manifest in sorted(manifests.values(), key=lambda m: m[field], reverse=not oldest):
        try:
            raw = raw_bytes(manifest["raw"])
            if (
                hashlib.sha256(raw).hexdigest() == manifest["sha256"]
                and manifest_for(manifest["raw"]) == manifest
            ):
                return manifest[field]
        except (OSError, ValueError, KeyError, zipfile.BadZipFile):
            continue
    return None


def byte_attribution_sample(store, now, cutoff, limit=200):
    """Bounded lower-bound byte estimates; categories can overlap."""
    ranges = protection_ranges(store, now)
    totals = dict(
        protected_active_bytes=0,
        protected_unresolved_ml_bytes=0,
        protected_lease_bytes=0,
        finalized_complete_deletable_bytes=0,
        finalized_incomplete_deletable_bytes=0,
    )
    rows = store.db.execute(
        "SELECT s.payload,p.archive,p.bytes FROM segments s "
        "LEFT JOIN segment_packs p ON p.segment_id=s.id WHERE NOT EXISTS "
        "(SELECT 1 FROM kv k WHERE k.key='pruned_segment:'||s.id) "
        "ORDER BY json_extract(s.payload,'$.max_receipt_ms') DESC LIMIT ?",
        (limit,),
    ).fetchall()
    for payload, archive, packed_bytes in rows:
        m = json.loads(payload)
        raw = Path(m["raw"])
        paths = [raw, raw.with_name(m["id"] + ".manifest.json")]
        if m.get("parquet"):
            paths.append(Path(m["parquet"]))
        size = sum(path.stat().st_size for path in paths if path.is_file())
        if not size and archive and Path(archive).is_file():
            size = packed_bytes  # Original member sizes approximate the packed share.
        if not size:
            continue
        start, end = m["min_receipt_ms"], m["max_receipt_ms"]
        reasons = {reason for a, b, reason in ranges if a <= end and b >= start}
        for reason, key in (
            ("active setup", "protected_active_bytes"),
            ("unresolved primary outcome", "protected_unresolved_ml_bytes"),
            ("replay/maintenance lease", "protected_lease_bytes"),
        ):
            if reason in reasons:
                totals[key] += size
        if reasons or end > cutoff:
            continue
        classifications = {
            r[0]
            for r in store.db.execute(
                "SELECT json_extract(l.payload,'$.classification') FROM ml_snapshots s "
                "JOIN ml_labels l ON l.snapshot_id=s.id AND l.policy='prints-v1' "
                "WHERE s.stage='decision' AND s.decision_ms BETWEEN ? AND ?",
                (start, end),
            )
        }
        if "incomplete" in classifications:
            totals["finalized_incomplete_deletable_bytes"] += size
        elif classifications:
            totals["finalized_complete_deletable_bytes"] += size
    return totals


def active_evidence_start(signal, now):
    """Retain unprocessed lifecycle tape plus overlap around durable live progress.

    Lifecycle restart consumes the stored cursor, entry/target touches and original
    plan, rather than replaying from creation. ML evidence has separate protection.
    Missing or inconsistent progress must keep the original interval protected.
    """
    origin = signal["created_ms"]
    coverage = signal.get("coverage", {})
    event = coverage.get("monitor_cursor_event_ms")
    receipt = coverage.get("monitor_cursor_receipt_ms")
    checked = coverage.get("last_monitor_ms")
    valid = (
        all(type(value) is int and origin <= value <= now for value in (event, receipt, checked))
        and checked >= max(event, receipt)
        and bool(coverage.get("last_checked_trade_id"))
    )
    return (min(event, receipt) if valid else origin) - 900_000


def protection_cutoff(store, now, cutoff):
    starts = []
    for (payload,) in store.db.execute(
        "SELECT payload FROM signals WHERE state NOT IN ('INVALIDATED','EXPIRED','RESOLVED')"
    ):
        s = json.loads(payload)
        starts.append(active_evidence_start(s, now))
    for row in store.db.execute("SELECT payload FROM observations WHERE status='FOLLOWING_LATE_OUTCOME'"):
        observation = json.loads(row[0])
        # Protect unprocessed observation evidence; durable checkpoints move this forward.
        starts.append(observation.get("cursor_ms", observation.get("terminal_ms", now)) - 900_000)
    through = store.get("recording_retention", {}).get("through_ms", 0)
    row = store.db.execute(
        "SELECT min(s.decision_ms) FROM ml_snapshots s WHERE s.stage='decision' AND s.decision_ms>? AND NOT EXISTS (SELECT 1 FROM ml_labels l WHERE l.snapshot_id=s.id)",
        (through,),
    ).fetchone()
    if row and row[0] is not None:
        starts.append(row[0] - 900_000)
    for row in store.db.execute("SELECT start_ms FROM storage_leases WHERE expires_ms>?", (now,)):
        starts.append(row[0])
    return min([cutoff] + starts)


def storage_status(store, settings):
    now = now_ms()
    used = directory_bytes(store.root)
    ranges = protection_ranges(store, now)
    cutoff = min((a for a, _, _ in ranges), default=now - 6 * 3_600_000)
    budget = settings.max_storage_gb * 1e9
    row = store.db.execute(
        "SELECT count(*),coalesce(sum(json_extract(payload,'$.rows')),0) FROM segments WHERE at_ms>?",
        (now - 3_600_000,),
    ).fetchone()
    raw_bytes = sum(directory_bytes(store.root / directory) for directory in ("segments", "packs"))
    oldest = replayable_boundary(store)
    newest = replayable_boundary(store, oldest=False)
    retention = store.get("recording_retention", {})
    from .recording_maintenance import inventory_status, planning

    # Estimates for the dashboard: no checksum pass over the archive. Cleanups verify.
    plan = planning(store, settings, now, verify_originals=False)
    estimated = dict(
        protected_active_bytes=plan["class_bytes"].get("PROTECTED_ACTIVE_SETUP", 0),
        protected_unresolved_ml_bytes=plan["class_bytes"].get("PROTECTED_UNRESOLVED_PRIMARY_ML", 0),
        protected_lease_bytes=plan["class_bytes"].get("PROTECTED_REPLAY_LEASE", 0),
        finalized_complete_deletable_bytes=plan["class_bytes"].get("DELETABLE_COMPLETE_LABEL_DURABLE", 0),
        finalized_incomplete_deletable_bytes=plan["class_bytes"].get("DELETABLE_FINALIZED_INCOMPLETE", 0),
    )
    result = dict(
        at_ms=now,
        retention_enabled=settings.recording_retention_enabled,
        usage_percent=round(100 * used / budget, 2),
        total_freed_bytes=retention.get("total_freed_bytes", 0),
        raw_retention_floor_minutes=getattr(settings, "ml_raw_retention_minutes", 60),
        pressure_raw_retention_floor_minutes=15,
        oldest_replayable_event_ms=oldest,
        newest_replayable_event_ms=newest,
        **estimated,
        byte_attribution="physical originals and mapped compressed member bytes; categories can overlap; ZIP overhead/unmapped residue excluded",
        pruned_complete_outcomes=retention.get("pruned_complete_outcomes", 0),
        pruned_incomplete_outcomes=retention.get("pruned_incomplete_outcomes", 0),
        skipped_unverifiable_count=retention.get("skipped_unverifiable", 0),
        used_bytes=used,
        budget_bytes=budget,
        usage_fraction=used / budget,
        pressure="aggressive safe cleanup"
        if used / budget >= 0.95
        else "safe cleanup"
        if used / budget >= 0.85
        else "compact"
        if used / budget >= 0.7
        else "normal",
        protected_before_ms=cutoff,
        raw_bytes=directory_bytes(store.root / "segments"),
        packed_bytes=directory_bytes(store.root / "packs"),
        maintenance=store.get("storage_maintenance", {}),
        last_compaction=store.get("last_compaction", {}),
        stale_leases=store.db.execute(
            "SELECT count(*) FROM storage_leases WHERE expires_ms<=?", (now,)
        ).fetchone()[0],
        permanent_bytes=used - raw_bytes,
        segments_last_hour=row[0],
        rows_last_hour=row[1],
        rows_per_segment=row[1] / row[0] if row[0] else None,
        retention=retention,
        leases=store.db.execute("SELECT count(*) FROM storage_leases WHERE expires_ms>?", (now,)).fetchone()[
            0
        ],
        policy="Preserve primary evidence, active plans, unresolved labels, replay leases and compact afterlife records",
        protected_intervals=[
            dict(start_ms=a, end_ms=b, reason=reason) for a, b, reason in sorted(ranges)[:20]
        ],
        protected_interval_count=len(ranges),
        primary_checkpoint={
            key: store.get("primary_materialization", {}).get(key)
            for key in ("checkpoint_version", "saved_ms", "cursor_ms", "pending", "verified_boundary_ms")
        },
    )
    deletable = plan["planned_reclaimed_bytes"]
    result.update(inventory_status(store, plan))
    result.update(
        deletable_bytes=deletable,
        scheduled_deletable_bytes=deletable,
        raw_reclaimable_bytes=deletable,
        raw_protected_bytes=plan["protected_bytes"],
        protected_bytes=max(0, used - deletable) if used >= budget * 0.85 else None,
        eligibility_measurement="scheduled cleanup under current pressure; null protection means not measured",
    )
    store.put("storage_status", result)
    return result


def prune_recordings(store, settings, at_ms=None, dry_run=False, force=False, max_reclaim_bytes=None):
    from .recording_maintenance import execute, planning

    if not settings.recording_retention_enabled:
        return {"status": "disabled"}
    claim = store.get("cleanup_run_claim_v212", {})
    if not dry_run and claim.get("expires_ms", 0) > now_ms():
        return dict(status="cleanup already running", run_id=claim.get("run_id"), freed_bytes=0)
    if not dry_run:
        from .cleanup_reconciliation import reconcile_failed_cleanup, storage_blocked

        reconciliation = reconcile_failed_cleanup(store)
        if storage_blocked(reconciliation):
            return dict(status="cleanup verification blocked", freed_bytes=0, reconciliation=reconciliation)
    usage = directory_bytes(store.root)
    if not force and usage < settings.max_storage_gb * 1e9 * 0.85:
        return dict(
            status="dry-run" if dry_run else "within budget",
            bytes_freed=0,
            freed_bytes=0,
            segments=[],
            archives=[],
        )
    if max_reclaim_bytes is None and not force:
        max_reclaim_bytes = max(0, usage - settings.max_storage_gb * 1e9 * 0.65)
    plan = planning(store, settings, at_ms, force, max_reclaim_bytes)
    return execute(store, settings, plan, dry_run)


def protection_ranges(store, now):
    """Protect only primary evidence and current readers, not unrelated history.

    Late observations consume public closed 1m candles (observations.advance),
    not recorder DOM/prints. Their durable checkpoints do not pin raw tape.
    """
    ranges = []
    for row in store.db.execute(
        "SELECT payload FROM signals WHERE state NOT IN ('INVALIDATED','EXPIRED','RESOLVED')"
    ):
        s = json.loads(row[0])
        ranges.append(
            (
                active_evidence_start(s, now),
                max(now, s.get("holding_deadline_ms") or s["expires_ms"]),
                "active setup",
            )
        )
    # Raw ticks are kept for an unresolved outcome so the ML labeller can read them.
    # With ML switched off nothing will ever label these, and swing decisions
    # otherwise pin days of recordings until the budget is full.
    unresolved = (
        store.db.execute(
            "SELECT s.decision_ms,s.payload,s.id FROM ml_snapshots s WHERE s.stage='decision' AND NOT EXISTS "
            "(SELECT 1 FROM ml_labels l WHERE l.snapshot_id=s.id AND l.policy='prints-v1')"
        )
        if store.get("ml_outcomes_protect_raw", True)
        else ()
    )
    for row in unresolved:
        snapshot = json.loads(row[1])
        horizon = snapshot.get("signal", {}).get("expected_hold_max", 240) * 60_000
        from .ml.checkpoint import consumed_cursor

        cursor = consumed_cursor(store, row[2], snapshot, now)
        start = max(row[0] - 900_000, cursor - 900_000) if cursor is not None else row[0] - 900_000
        ranges.append((start, max(start, row[0] + horizon + 60_000), "unresolved primary outcome"))
        if cursor is not None:
            # A recorder can publish an older receipt after replay's frozen view.
            # Such bytes have not necessarily been consumed by this checkpoint.
            boundary = store.get("primary_materialization")["verified_boundary_ms"]
            for a, b in store.db.execute(
                "SELECT json_extract(payload,'$.min_receipt_ms'),json_extract(payload,'$.max_receipt_ms') "
                "FROM segments WHERE at_ms>? AND json_extract(payload,'$.min_receipt_ms')<=? "
                "AND json_extract(payload,'$.max_receipt_ms')>=?",
                (boundary, cursor, row[0] - 900_000),
            ).fetchall():
                ranges.append((a, b, "unresolved primary outcome"))
    ranges.extend(
        (r[0], r[1], "replay/maintenance lease")
        for r in store.db.execute("SELECT start_ms,end_ms FROM storage_leases WHERE expires_ms>?", (now,))
    )
    return ranges


def maintain(store, settings):
    """Pressure policy is budget-relative, including controlled 10 GB deployments."""
    from .capacity import cleanup_blocked_health
    from .cleanup_reconciliation import LATCH, reconcile_failed_cleanup, storage_blocked
    from .leases import reap
    from .packing import compact

    reap(store)
    usage = directory_bytes(store.root) / (settings.max_storage_gb * 1e9)
    state = (
        "EMERGENCY_SAFE_MAINTENANCE"
        if usage >= 0.95
        else "PRUNING"
        if usage >= 0.85
        else "COMPACTING"
        if usage >= 0.7
        else "NORMAL"
    )
    result = dict(at_ms=now_ms(), state=state, usage_before=usage)
    reconciliation = reconcile_failed_cleanup(store)
    if settings.recording_retention_enabled and storage_blocked(reconciliation):
        result.update(cleanup_blocked_health(reconciliation))
        result["usage_after"] = usage
        store.put("storage_maintenance", result)
        return result
    if (
        settings.recording_retention_enabled
        and usage >= 0.7
        and store.get(LATCH, {}).get("status") != "FAILED"
    ):
        result["compaction"] = compact(store, limit=600 if usage >= 0.85 else 100)
    if settings.recording_retention_enabled and usage >= 0.85:
        result["pruning"] = prune_recordings(store, settings)
    after = directory_bytes(store.root) / (settings.max_storage_gb * 1e9)
    result["usage_after"] = after
    cleanup = result.get("pruning", {})
    if cleanup.get("status") == "cleanup verification blocked":
        result.update(cleanup_blocked_health(cleanup["reconciliation"]))
    elif cleanup.get("status") == "cleanup already running":
        result.update(state="CLEANUP_RUNNING", run_id=cleanup.get("run_id"))
    elif after >= 0.95:
        result["state"] = "STORAGE_BACKPRESSURE"
    store.put("storage_maintenance", result)
    return result
