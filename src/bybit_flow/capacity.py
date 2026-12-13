"""Small local-only outcome/retention worker, independent of optional ML fitting.

Only existing prints-v1 materialization and verified safe retention run here.
No network, training, promotion, synthetic labels or evidence-policy changes.
"""

import json
import sqlite3
import time
from pathlib import Path

from .cleanup_reconciliation import LATCH, reconcile_failed_cleanup, storage_blocked
from .storage import Store, directory_bytes, now_ms


def manifest_batch(store, after_ms, boundary, limit=16, max_input_bytes=64_000_000):
    """Choose a chronological prefix; never split overlapping/equal receipt spans."""
    rows = store.db.execute(
        "SELECT s.payload,p.bytes FROM segments s LEFT JOIN segment_packs p ON p.segment_id=s.id "
        "WHERE s.at_ms<=? AND json_extract(s.payload,'$.max_receipt_ms')>? "
        "AND NOT EXISTS (SELECT 1 FROM kv WHERE key='pruned_segment:'||s.id) "
        "ORDER BY json_extract(s.payload,'$.min_receipt_ms'),s.id LIMIT ?",
        (boundary, after_ms, max(128, limit + 1) + 1),
    ).fetchall()
    chosen, size, end = [], 0, -1
    for payload, packed_bytes in rows:
        manifest = json.loads(payload)
        if len(chosen) >= limit and manifest["min_receipt_ms"] > end:
            break
        path = Path(manifest["raw"])
        size += path.stat().st_size if path.is_file() else packed_bytes or 0
        if len(chosen) >= 128 or size > max_input_bytes:
            raise ValueError("Recording overlap group or segment exceeds bounded upkeep budget")
        chosen.append(manifest)
        end = max(end, manifest["max_receipt_ms"])
    return chosen, len(chosen) < len(rows), size


def step(settings, store, *, at_ms=None, max_segments=16):
    from .ml.labels import label_recordings
    from .ml.recordings import replay_start, worker_rows
    from .raw_retirement import automatic as retire_unused
    from .retention import prune_recordings

    now = now_ms() if at_ms is None else at_ms
    used = directory_bytes(store.root)
    budget = settings.max_storage_gb * 1e9
    previous = store.get("capacity_health", {})
    inventory = store.get("storage_status", {})
    verification = store.get(LATCH, {})
    result = dict(
        at_ms=now,
        used_bytes=used,
        budget_bytes=budget,
        reclaimable_bytes=inventory.get("deletable_bytes"),
        protected_bytes=inventory.get("protected_bytes"),
        permanent_bytes=inventory.get("permanent_bytes"),
        inventory_at_ms=inventory.get("at_ms"),
        cleanup_verification_state=verification.get("status"),
    )
    targeted = retire_unused(store, settings, used, now)
    if targeted:
        result["raw_retirement"] = {
            k: targeted.get(k) for k in ("status", "run_id", "freed_bytes", "retired_segments", "reason")
        }
        if targeted.get("freed_bytes"):
            used = directory_bytes(store.root)
            result["used_bytes"] = used
    reconciliation = reconcile_failed_cleanup(store)
    if storage_blocked(reconciliation):
        return result | cleanup_blocked_health(reconciliation)
    if used < budget * 0.85:
        return result | dict(state="NORMAL")
    if store.get("ml_outcomes_protect_raw", True) is False:
        # ML is off, so no outcome will be labelled from these recordings. Replaying
        # them first (16 segments a step, from the last checkpoint) only held the
        # cleanup lock for hours while the budget stayed full. Prune straight to
        # the same 65% level routine retention aims for.
        prune = prune_recordings(store, settings, force=True, max_reclaim_bytes=max(0, used - budget * 0.65))
        if prune.get("status") == "cleanup verification blocked":
            return result | cleanup_blocked_health(prune["reconciliation"])
        running = prune.get("status") == "cleanup already running"
        return result | dict(
            state="CLEANUP_RUNNING" if running else "PRUNED_WITHOUT_LABELLING",
            freed_bytes=prune.get("freed_bytes", 0),
            used_bytes=directory_bytes(store.root),
            last_success_ms=now_ms(),
            run_id=prune.get("run_id"),
        )
    # A healthy regular materializer owns the same work. Do not replay every poll.
    if now - previous.get("last_success_ms", 0) < 60_000:
        return previous | dict(at_ms=now)
    cursor = store.get("primary_materialization", {}).get("cursor_ms")
    start = replay_start(store, cursor)
    batch, more, input_bytes = manifest_batch(store, start, now, max_segments)
    result.update(state="MATERIALIZING", segments=len(batch), input_bytes=input_bytes)
    store.put("capacity_health", result)
    # A truncated batch is NOT the end of recorded history. In particular, do not
    # substitute wall time and incorrectly mark later positions incomplete.
    labels = label_recordings(
        store,
        worker_rows(store, after_ms=cursor, manifests=batch, audit_corrupt=True),
        settings,
        incremental=True,
        observed_until_ms=None if more else now,
    )
    prune = prune_recordings(store, settings, force=True, max_reclaim_bytes=256_000_000)
    used = directory_bytes(store.root)
    if prune.get("status") == "cleanup verification blocked":
        return result | cleanup_blocked_health(prune["reconciliation"]) | dict(used_bytes=used)
    running = prune.get("status") == "cleanup already running"
    blocked = used >= budget and not prune.get("freed_bytes", 0) and not running
    permanent = used - sum(directory_bytes(store.root / folder) for folder in ("segments", "packs"))
    recording_audit = store.get("ml_recordings", {})
    result.update(
        state="CLEANUP_RUNNING"
        if running
        else "PROTECTED_CAPACITY_BLOCKED"
        if blocked
        else "CATCHING_UP"
        if more
        else "OBSERVED",
        last_success_ms=now_ms(),
        cursor_ms=store.get("primary_materialization", {}).get("cursor_ms"),
        more=more,
        outcomes=len(labels["outcomes"]),
        complete=labels["complete"],
        freed_bytes=prune.get("freed_bytes", 0),
        used_bytes=used,
        permanent_bytes=permanent,
        run_id=prune.get("run_id"),
        cleanup_verification_state=store.get(LATCH, {}).get("status"),
        recoverability=reconciliation["state"],
        audited_recording_gaps=recording_audit.get("excluded", 0) if batch else 0,
        reason=(
            "Permanent data alone fills the recording budget"
            if permanent >= budget
            else "Protected and permanent data leave insufficient recording capacity"
        )
        if blocked
        else None,
    )
    store.put("capacity_health", result)
    return result


def cleanup_blocked_health(reconciliation):
    return dict(
        state="CLEANUP_VERIFICATION_BLOCKED",
        cause_code="CLEANUP_EVIDENCE_INVARIANT",
        cleanup_verification_state="FAILED",
        reason=reconciliation["reason"],
        run_id=reconciliation["failed_run"],
        recoverability=reconciliation["state"],
    )


def error_health(exc):
    from .db_runtime import busy
    from .diagnostics import cause_code

    deferred = isinstance(exc, sqlite3.OperationalError) and busy(exc)
    # Do not persist arbitrary exception text, which can contain paths or SQL.
    return dict(
        at_ms=now_ms(),
        state="DEFERRED_SQLITE_BUSY" if deferred else "ERROR",
        error_type=type(exc).__name__,
        cause_code="SQLITE_BUSY" if deferred else cause_code(exc),
        reason="SQLite writer busy; retry scheduled"
        if deferred
        else "Storage maintenance could not complete",
    )


TICK_DIGEST_KEY = "tick_digest_health"
# The maintenance container has 512 MB and a quarter CPU. A part of 120 segments
# (about 30 minutes of recording at the 15 s flush) keeps one part's arrays in the
# tens of megabytes. A call also stops after 20 s and publishes what it read, so a
# deploy's 30 s stop grace period does not kill it mid-run; the next poll continues.
TICK_DIGEST_PART_SEGMENTS = 120
TICK_DIGEST_MAX_SEGMENTS = 240
TICK_DIGEST_SECONDS = 20
TICK_DIGEST_SUMMARY = (
    "segments",
    "unreadable",
    "no_manifest",
    "trades",
    "parts",
    "last",
    "newest_event_ms",
    "behind_ms",
    "newest_segment_age_ms",
    "gaps",
    "gap_ms",
    "gaps_total",
    "gap_max_ms",
    "last_gap_from_ms",
    "last_gap_to_ms",
    "unreadable_total",
    "last_unreadable",
    "last_unreadable_ms",
    "failing_segment",
    "failing_attempts",
    "failing_error",
    "verified",
    "checksum_mismatch",
    "unverified",
    "verified_total",
    "checksum_mismatch_total",
    "last_checksum_mismatch",
    "last_checksum_mismatch_ms",
    "unverified_total",
    "size_bytes",
    "cap_bytes",
    "pending",
    "more",
)


def tick_digest_step(settings, store, *, at_ms=None):
    """Digest recorded ticks into `<data_dir>/ticks` when due; never raises.

    Due once every `tick_digest_minutes`, and on the next poll while a capped call
    left segments behind, so the digest keeps pace with the recorder. The status
    holds counts and an error type only, never exception text or paths.
    """
    if not getattr(settings, "tick_digest", False):
        return None
    now = now_ms() if at_ms is None else at_ms
    status = dict(at_ms=now)
    try:
        root = Path(settings.data_dir)
        try:
            previous = store.get(TICK_DIGEST_KEY) or {}
        except Exception:
            previous = {}
        last_run = previous.get("at_ms") or 0
        try:
            # Without a readable status, the digest's own state is the last run's time.
            last_run = max(last_run, int((root / "ticks" / "state.json").stat().st_mtime * 1000))
        except OSError:
            pass
        interval = getattr(settings, "tick_digest_minutes", 30) * 60_000
        if not previous.get("more") and 0 <= now - last_run < interval:
            if (_stored(store, TICK_PROGRESS_KEY) or {}).get("state") == "MEASURING":
                tick_progress_step(settings, store, at_ms=now)  # Parts left to read: continue.
            return None
        from .tick_digest import OutputUnavailable, digest

        try:
            summary = digest(
                root / "segments",
                root / "ticks",
                part_segments=TICK_DIGEST_PART_SEGMENTS,
                max_segments=TICK_DIGEST_MAX_SEGMENTS,
                max_bytes=getattr(settings, "tick_digest_max_gb", 4.0) * 1e9,
                time_budget_s=TICK_DIGEST_SECONDS,
                at_ms=now,
            )
        except OutputUnavailable as exc:
            status.update(state="OUTPUT_UNAVAILABLE", error_type=type(exc.__cause__ or exc).__name__)
        else:
            status.update(
                state="SKIPPED_LOCKED"
                if summary.get("locked")
                else "CAPPED"
                if summary.get("capped")
                else "CATCHING_UP"
                if summary["more"]
                else "DIGESTED",
                **{k: summary.get(k) for k in TICK_DIGEST_SUMMARY},
            )
    except Exception as exc:  # Research sink: a failure is recorded, never raised.
        status.update(state="ERROR", error_type=type(exc).__name__)
    if "error_type" in status:
        try:  # What is stuck and how far behind stays visible through a failed run.
            from .tick_digest import persistent_fields

            root = Path(settings.data_dir)
            status.update(persistent_fields(root / "ticks", root / "segments"))
        except Exception:
            pass
    try:
        store.put(TICK_DIGEST_KEY, status)
    except Exception:
        pass  # A busy database must not stop maintenance; the next due run reports again.
    tick_progress_step(settings, store, at_ms=now)
    return status


# Progress toward the tick rules' re-run point (`tick_progress`), read by the dashboard and digest.
TICK_PROGRESS_KEY = "tick_dataset_progress"


def _stored(store, key):
    try:
        return store.get(key)
    except Exception:
        return None


def tick_progress_step(settings, store, *, at_ms=None):
    """Store the digest's progress toward the tick rules' re-run point; display only, never raises.

    A failure keeps the last measured numbers and records the error type (never its
    text, which can hold paths) beside them.
    """
    now = now_ms() if at_ms is None else at_ms
    try:
        from . import tick_progress

        result = tick_progress.update(
            Path(settings.data_dir) / "ticks",
            max_parts=tick_progress.MAX_PARTS,
            time_budget_s=tick_progress.SECONDS,
            at_ms=now,
        )
        if result is None:
            return None  # No digest directory yet: nothing measured, nothing stored.
    except Exception as exc:
        result = (_stored(store, TICK_PROGRESS_KEY) or {}) | dict(
            error_at_ms=now, state="ERROR", error_type=type(exc).__name__
        )
    try:
        store.put(TICK_PROGRESS_KEY, result)
    except Exception:
        pass  # A busy database must not stop maintenance; the next run measures again.
    return result


def main():
    from .config import Settings

    settings = Settings()
    while True:
        store = None
        result = dict(at_ms=now_ms(), state="INTERRUPTED")
        try:
            store = Store(settings.data_dir)
            result = step(settings, store)
        except BlockingIOError:
            result = dict(at_ms=now_ms(), state="DEFERRED_PRIMARY_OWNER")
        except Exception as exc:
            result = error_health(exc)
            if store:
                result.update(
                    used_bytes=directory_bytes(store.root), budget_bytes=settings.max_storage_gb * 1e9
                )
        finally:
            if store:
                try:
                    store.put("capacity_health", result)
                except sqlite3.OperationalError:
                    pass  # The log remains available when the diagnostic write is busy.
                # After maintenance has recorded its result; holds no transaction while reading files.
                tick_digest_step(settings, store)
                store.close()
        print(json.dumps(result), flush=True)
        time.sleep(30)


if __name__ == "__main__":
    main()
