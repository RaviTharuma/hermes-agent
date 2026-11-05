"""Opt-in phase samples for dashboard admission, pre-message.start, and /api/status.

When ``HERMES_DASHBOARD_PHASE_CSV`` is set, append one CSV row per observed phase
transition. Fail-open: lock contention, disk errors and missing paths never raise
into the turn or status path. Rows carry session/request/turn ids only — never
prompts, tokens, or secrets. Local CSV only; no telemetry.
"""

from __future__ import annotations

import atexit
import csv
import logging
import os
import queue
import threading
import time
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

_LOG = logging.getLogger(__name__)
_ENV_PATH = "HERMES_DASHBOARD_PHASE_CSV"
_HEADER = (
    "timestamp_utc",
    "kind",
    "phase",
    "session_id",
    "request_id",
    "turn_id",
    "event_type",
    "duration_ms",
    "emit_wall_ns",
    "parent_read_wall_ns",
    "ws_publish_wall_ns",
    "detail",
)
# Async writer: GIL-heavy turns must not contend on CSV I/O or drop most samples.
_WRITE_QUEUE: queue.SimpleQueue[tuple[Path, tuple[Any, ...]] | None] = (
    queue.SimpleQueue()
)
_WRITER_LOCK = threading.Lock()
_WRITER_STARTED = False
_MAX_QUEUED = 4096
_QUEUED = 0
_QUEUED_LOCK = threading.Lock()

# Path order for "first queueing segment" — admission → child pre-start → rpc → REST.
_PRESTART_ORDER = (
    "admission:enqueue_pending",
    "admission:pipe_write",
    "child_prestart:pipe_read",
    "child_prestart:executor_submit",
    "child_prestart:turn_handler_entry",
    "child_prestart:session_ready",
    "child_prestart:lease_install",
    "child_prestart:inflight_arm",
    "child_prestart:persist_reopen",
    "child_prestart:undo_hook",
    "child_prestart:branch_seed",
    "child_prestart:admit_prompt",
    "child_prestart:message_start_emit",
)
_RPC_ORDER = (
    "rpc_hop:parent_read",
    "rpc_hop:ws_publish",
)
_REST_ORDER = (
    "rest_status:accept_to_handler",
    "rest_status:config_version",
    "rest_status:gateway",
    "rest_status:topology",
    "rest_status:active_sessions",
    "rest_status:auth_and_body",
    "rest_status:components",
    "rest_status:advisory_pressure",
    "rest_status:finalize",
)
_QUEUE_ORDER = _PRESTART_ORDER + _RPC_ORDER + _REST_ORDER
_SLOW_FLOOR_MS = 5.0


def configured_path() -> Path | None:
    """Return the explicitly configured phase-sample path, if any."""
    raw = os.environ.get(_ENV_PATH, "").strip()
    return Path(raw).expanduser() if raw else None


def enabled() -> bool:
    """True when phase sampling is opted in for this process."""
    return configured_path() is not None


def _utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def wall_ns() -> int:
    """Wall clock nanoseconds for cross-process phase correlation."""
    return time.time_ns()


def _write_row(path: Path, row: tuple[Any, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    new_file = not path.exists() or path.stat().st_size == 0
    with path.open("a", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        if new_file:
            writer.writerow(_HEADER)
        writer.writerow(row)
        handle.flush()


def _writer_loop() -> None:
    global _QUEUED
    while True:
        item = _WRITE_QUEUE.get()
        if item is None:
            break
        path, row = item
        try:
            _write_row(path, row)
        except Exception:  # health: allow BLE001 -- CSV writer must never raise into turn/status paths
            _LOG.debug("dashboard phase CSV write failed", exc_info=True)  # health: allow S110 -- drop sample; next rows retry
        with _QUEUED_LOCK:
            _QUEUED = max(0, _QUEUED - 1)


def _ensure_writer() -> None:
    global _WRITER_STARTED
    if _WRITER_STARTED:
        return
    with _WRITER_LOCK:
        if _WRITER_STARTED:
            return
        # health: allow HX012 -- daemon CSV writer has no profile ContextVars; path is process-global
        threading.Thread(
            target=_writer_loop, name="dashboard-phase-csv-writer", daemon=True
        ).start()
        atexit.register(_flush_writer)
        _WRITER_STARTED = True


def flush_phase_samples(timeout_s: float = 0.5) -> None:
    """Block until queued samples drain (tests / harness / child exit). Never raises."""
    deadline = time.monotonic() + max(0.0, timeout_s)
    while time.monotonic() < deadline:
        with _QUEUED_LOCK:
            if _QUEUED <= 0:
                return
        time.sleep(0.01)


def _flush_writer() -> None:
    """atexit hook: drain without stopping the writer thread."""
    flush_phase_samples(0.2)


def append_phase(
    *,
    kind: str,
    phase: str,
    duration_ms: float | None = None,
    session_id: str = "",
    request_id: str = "",
    turn_id: str = "",
    event_type: str = "",
    emit_wall_ns: int | None = None,
    parent_read_wall_ns: int | None = None,
    ws_publish_wall_ns: int | None = None,
    detail: str = "",
) -> Path | None:
    """Append one phase sample when the env opt-in is set. Never raises."""
    global _QUEUED
    path = configured_path()
    if path is None:
        return None
    row = (
        _utc_now(),
        kind,
        phase,
        session_id,
        request_id,
        turn_id,
        event_type,
        "" if duration_ms is None else f"{max(0.0, float(duration_ms)):.3f}",
        "" if emit_wall_ns is None else str(int(emit_wall_ns)),
        "" if parent_read_wall_ns is None else str(int(parent_read_wall_ns)),
        "" if ws_publish_wall_ns is None else str(int(ws_publish_wall_ns)),
        detail,
    )
    try:
        with _QUEUED_LOCK:
            if _QUEUED >= _MAX_QUEUED:
                return None
            _QUEUED += 1
        _ensure_writer()
        _WRITE_QUEUE.put_nowait((path, row))
        return path
    except Exception:  # health: allow BLE001 -- queue/backpressure drops the sample; turn path stays live
        with _QUEUED_LOCK:
            _QUEUED = max(0, _QUEUED - 1)
        _LOG.debug("dashboard phase sample enqueue failed", exc_info=True)
        return None


class PhaseTrace:
    """Accumulate consecutive phase durations for one correlated operation."""

    __slots__ = (
        "_active",
        "_kind",
        "_last",
        "_request_id",
        "_session_id",
        "_started",
        "_turn_id",
    )

    def __init__(
        self,
        kind: str,
        *,
        session_id: str = "",
        request_id: str = "",
        turn_id: str = "",
    ) -> None:
        self._active = enabled()
        self._kind = kind
        self._session_id = session_id
        self._request_id = request_id
        self._turn_id = turn_id
        now = time.perf_counter()
        self._started = now
        self._last = now

    @property
    def active(self) -> bool:
        return self._active

    def mark(self, phase: str, *, detail: str = "", event_type: str = "") -> None:
        if not self._active:
            return
        now = time.perf_counter()
        append_phase(
            kind=self._kind,
            phase=phase,
            duration_ms=(now - self._last) * 1000.0,
            session_id=self._session_id,
            request_id=self._request_id,
            turn_id=self._turn_id,
            event_type=event_type,
            detail=detail
            or f"since_prev;total_ms={(now - self._started) * 1000.0:.3f}",
        )
        self._last = now

    def mark_absolute(
        self,
        phase: str,
        *,
        duration_ms: float,
        detail: str = "",
        event_type: str = "",
        emit_wall_ns: int | None = None,
        parent_read_wall_ns: int | None = None,
        ws_publish_wall_ns: int | None = None,
    ) -> None:
        """Record a phase whose duration is measured outside the consecutive clock."""
        if not self._active:
            return
        append_phase(
            kind=self._kind,
            phase=phase,
            duration_ms=duration_ms,
            session_id=self._session_id,
            request_id=self._request_id,
            turn_id=self._turn_id,
            event_type=event_type,
            emit_wall_ns=emit_wall_ns,
            parent_read_wall_ns=parent_read_wall_ns,
            ws_publish_wall_ns=ws_publish_wall_ns,
            detail=detail or "absolute",
        )
        self._last = time.perf_counter()


class RestStatusTrace(PhaseTrace):
    """Accumulate /api/status phase durations from handler entry."""

    def __init__(self, *, request_id: str = "") -> None:
        super().__init__("rest_status", request_id=request_id)


def record_rpc_hop(
    *,
    session_id: str,
    event_type: str,
    emit_wall_ns: int | None,
    parent_read_wall_ns: int,
    ws_publish_wall_ns: int,
    request_id: str = "",
    turn_id: str = "",
) -> None:
    """Record child→parent→ws hop timings for one relayed RPC event."""
    pipe_ms = None
    if emit_wall_ns is not None and emit_wall_ns > 0:
        pipe_ms = max(0.0, (parent_read_wall_ns - emit_wall_ns) / 1_000_000.0)
    parent_to_ws_ms = max(0.0, (ws_publish_wall_ns - parent_read_wall_ns) / 1_000_000.0)
    append_phase(
        kind="rpc_hop",
        phase="child_emit",
        duration_ms=0.0,
        session_id=session_id,
        request_id=request_id,
        turn_id=turn_id,
        event_type=event_type,
        emit_wall_ns=emit_wall_ns,
        parent_read_wall_ns=parent_read_wall_ns,
        ws_publish_wall_ns=ws_publish_wall_ns,
        detail="anchor",
    )
    if pipe_ms is not None:
        append_phase(
            kind="rpc_hop",
            phase="parent_read",
            duration_ms=pipe_ms,
            session_id=session_id,
            request_id=request_id,
            turn_id=turn_id,
            event_type=event_type,
            emit_wall_ns=emit_wall_ns,
            parent_read_wall_ns=parent_read_wall_ns,
            ws_publish_wall_ns=ws_publish_wall_ns,
            detail="since_child_emit",
        )
    append_phase(
        kind="rpc_hop",
        phase="ws_publish",
        duration_ms=parent_to_ws_ms,
        session_id=session_id,
        request_id=request_id,
        turn_id=turn_id,
        event_type=event_type,
        emit_wall_ns=emit_wall_ns,
        parent_read_wall_ns=parent_read_wall_ns,
        ws_publish_wall_ns=ws_publish_wall_ns,
        detail="since_parent_read",
    )


def _pct(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    if not ordered:
        return 0.0
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * fraction
    lo, hi = int(rank), min(int(rank) + 1, len(ordered) - 1)
    frac = rank - lo
    return ordered[lo] * (1.0 - frac) + ordered[hi] * frac


def _phase_stats(buckets: dict[str, list[float]]) -> dict[str, dict[str, float | int]]:
    return {
        key: {
            "count": len(vals),
            "p50_ms": _pct(vals, 0.50),
            "p95_ms": _pct(vals, 0.95),
            "max_ms": max(vals) if vals else 0.0,
        }
        for key, vals in sorted(buckets.items())
    }


def _first_slow(
    phases: dict[str, dict[str, float | int]], order: tuple[str, ...]
) -> dict[str, Any] | None:
    for key in order:
        stats = phases.get(key)
        if stats and stats["count"] and float(stats["p50_ms"]) >= _SLOW_FLOOR_MS:
            return {"phase": key, **stats}
    return None


def _dominant(
    phases: dict[str, dict[str, float | int]], order: tuple[str, ...]
) -> dict[str, Any] | None:
    present = [key for key in order if key in phases and phases[key]["count"]]
    if not present:
        return None
    key = max(present, key=lambda k: float(phases[k]["p95_ms"]))
    return {"phase": key, **phases[key]}


def summarize_first_queue(path: str | Path) -> dict[str, Any]:
    """Return per-phase p50/p95 and the first/dominant slow segments by path family."""
    buckets: dict[str, list[float]] = defaultdict(list)
    with Path(path).expanduser().open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            try:
                duration = float(row.get("duration_ms") or "")
            except ValueError:
                continue
            key = f"{row.get('kind')}:{row.get('phase')}"
            if row.get("detail") == "anchor":
                continue
            buckets[key].append(duration)

    phases = _phase_stats(buckets)
    first = _first_slow(phases, _QUEUE_ORDER)
    if first is None and phases:
        key = max(phases, key=lambda k: float(phases[k]["p50_ms"]))
        first = {"phase": key, **phases[key]}

    prestart_first = _first_slow(phases, _PRESTART_ORDER)
    rest_first = _first_slow(phases, _REST_ORDER)
    return {
        "phases": phases,
        "first_queueing_segment": first,
        "first_prestart_segment": prestart_first or _dominant(phases, _PRESTART_ORDER),
        "dominant_prestart_segment": _dominant(phases, _PRESTART_ORDER),
        "first_rest_segment": rest_first or _dominant(phases, _REST_ORDER),
        "dominant_rest_segment": _dominant(phases, _REST_ORDER),
    }


def stamp_turn_start_for_phase(frame: dict[str, Any]) -> None:
    """Parent/child pipe-read stamps on ``turn.start`` when sampling is on."""
    if not enabled():
        return
    frame["_phase_pipe_read_wall_ns"] = time.time_ns()
    frame["_phase_handle_perf"] = time.perf_counter()


def stamp_executor_submit_for_phase(frame: dict[str, Any]) -> None:
    """Mark executor submit time when sampling is on."""
    if not enabled():
        return
    frame["_phase_executor_submit_perf"] = time.perf_counter()


def maybe_stamp_emit_wall(frame: dict[str, Any]) -> None:
    """Add ``emit_wall_ns`` for parent hop correlation when sampling is on."""
    if "emit_wall_ns" not in frame and enabled():
        frame["emit_wall_ns"] = time.time_ns()


def begin_child_prestart_trace(
    frame: dict[str, Any],
    *,
    sid: str,
    request_id: str,
    turn_id: str,
) -> PhaseTrace | None:
    """Build a child pre-message.start phase trace, or None when sampling is off/fails."""
    if not enabled():
        return None
    try:
        phase = PhaseTrace(
            "child_prestart", session_id=sid, request_id=request_id, turn_id=turn_id)
        admit_raw = frame.get("admit_wall_ns")
        read_raw = frame.get("_phase_pipe_read_wall_ns")
        if admit_raw is not None and read_raw is not None:
            phase.mark_absolute(
                "pipe_read",
                duration_ms=max(0.0, (int(read_raw) - int(admit_raw)) / 1_000_000.0),
                detail="since_admit_wall",
                emit_wall_ns=int(admit_raw),
                parent_read_wall_ns=int(read_raw),
            )
        submit_perf = frame.get("_phase_executor_submit_perf")
        handle_perf = frame.get("_phase_handle_perf")
        if submit_perf is not None and handle_perf is not None:
            phase.mark_absolute(
                "executor_submit",
                duration_ms=max(0.0, (float(submit_perf) - float(handle_perf)) * 1000.0),
                detail="handle_to_submit",
            )
        if submit_perf is not None:
            phase.mark_absolute(
                "turn_handler_entry",
                duration_ms=max(0.0, (time.perf_counter() - float(submit_perf)) * 1000.0),
                detail="executor_queue_to_handler",
            )
        else:
            phase.mark("turn_handler_entry")
        return phase
    except Exception:  # health: allow BLE001 -- phase tracing must never abort a compute-host turn
        _LOG.debug("dashboard child prestart phase sample not started", exc_info=True)
        return None


def install_status_phase_middleware(app: Any) -> None:
    """Stamp /api/status accept time for accept→handler delay when sampling is on."""

    @app.middleware("http")
    async def _dashboard_phase_accept(request: Any, call_next: Any) -> Any:
        try:
            if request.url.path == "/api/status" and enabled():
                request.state.hermes_phase_accept_perf = time.perf_counter()
        except Exception:  # health: allow BLE001 -- accept stamp is best-effort; request must proceed
            _LOG.debug(  # health: allow S110 -- missing stamp omits accept_to_handler only
                "dashboard status accept stamp failed", exc_info=True)
        return await call_next(request)
