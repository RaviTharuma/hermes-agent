#!/usr/bin/env python3
"""Three-lane GIL-heavy dashboard load with child/parent/ws/REST phase samples."""

from __future__ import annotations

import argparse
import csv
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

import importlib.util

_ISO_PATH = REPO_ROOT / "scripts" / "iso-certify.py"
_ISO_SPEC = importlib.util.spec_from_file_location("hermes_iso_certify", _ISO_PATH)
if _ISO_SPEC is None or _ISO_SPEC.loader is None:
    raise RuntimeError(f"cannot load {_ISO_PATH}")
_ISO = importlib.util.module_from_spec(_ISO_SPEC)
_ISO_SPEC.loader.exec_module(_ISO)
ScratchDashboard = _ISO.ScratchDashboard
WSClient = _ISO.WSClient
free_port = _ISO.free_port
probe_loop = _ISO.probe_loop
seed_scratch_home = _ISO.seed_scratch_home
summarize = _ISO.summarize
warmup_serving = _ISO.warmup_serving


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def payload_type(obj: dict[str, Any]) -> str:
    return str((obj.get("params") or {}).get("type") or "")


def payload_session_id(obj: dict[str, Any]) -> str:
    params = obj.get("params") or {}
    payload = params.get("payload") or {}
    return str(params.get("session_id") or payload.get("session_id") or "")


def wait_turn_event(
    cli: WSClient, sid: str, allowed: set[str], timeout: float
) -> dict[str, Any]:
    return cli._recv_until(
        lambda obj: (
            obj.get("method") == "event"
            and payload_type(obj) in allowed
            and (not payload_session_id(obj) or payload_session_id(obj) == sid)
        ),
        timeout=timeout,
    )


def drive_lane(
    lane_id: int,
    port: int,
    token: str,
    barrier: threading.Barrier,
    rounds: int,
    turn_spec: dict[str, Any],
    records: list[dict[str, Any]],
    lane_summaries: list[dict[str, Any]],
) -> None:
    summary: dict[str, Any] = {"lane": lane_id, "errors": [], "rounds": 0}
    cli: WSClient | None = None
    try:
        cli = WSClient(port, token)
        created = cli.rpc(
            "session.create", {"cols": 80, "source": "pr5-loaded-trial"}, timeout=30
        )
        sid = str(
            ((created.get("result") or {}).get("session_id"))
            or ((created.get("result") or {}).get("id"))
            or ""
        )
        if not sid:
            raise RuntimeError(f"session.create failed: {created}")
        summary["session_id"] = sid
        spec_text = json.dumps(turn_spec, sort_keys=True)

        for round_id in range(rounds):
            barrier.wait(timeout=15)
            sent_wall = utc_now()
            sent = time.perf_counter()
            rid = cli.send_only("prompt.submit", {"session_id": sid, "text": spec_text})
            ack_at: float | None = None
            started_at: float | None = None
            first_delta_at: float | None = None
            completed_at: float | None = None
            delta_count = 0
            error = ""
            # Isolation cold session_ready can exceed 1s per lane and serialize on the
            # child GIL; keep headroom so later rounds still complete under load.
            deadline = time.perf_counter() + max(
                45.0, float(turn_spec.get("duration_s", 1.5)) + 30.0
            )

            while time.perf_counter() < deadline and completed_at is None and not error:
                remaining = max(0.05, deadline - time.perf_counter())
                try:
                    obj = cli._recv_until(
                        lambda item: (
                            item.get("id") == rid
                            or (
                                item.get("method") == "event"
                                and payload_type(item)
                                in {
                                    "message.start",
                                    "message.delta",
                                    "message.complete",
                                    "error",
                                }
                            )
                        ),
                        timeout=remaining,
                    )
                except TimeoutError:
                    error = "turn timeout"
                    break
                now = time.perf_counter()
                if obj.get("id") == rid:
                    if obj.get("error"):
                        error = f"prompt.submit RPC: {obj['error']}"
                    else:
                        ack_at = now
                    continue
                ptype = payload_type(obj)
                event_sid = payload_session_id(obj)
                if event_sid and event_sid != sid:
                    continue

                def _on_start() -> None:
                    nonlocal started_at
                    started_at = started_at or now

                def _on_delta() -> None:
                    nonlocal delta_count, first_delta_at
                    delta_count += 1
                    params = obj.get("params") or {}
                    payload = params.get("payload") or {}
                    text = (
                        payload.get("text")
                        or payload.get("delta")
                        or params.get("text")
                        or ""
                    )
                    if text and first_delta_at is None:
                        first_delta_at = now

                def _on_complete() -> None:
                    nonlocal completed_at
                    if started_at:
                        completed_at = now

                def _on_error() -> None:
                    nonlocal error
                    params = obj.get("params") or {}
                    payload = params.get("payload") or {}
                    error = str(
                        payload.get("message") or params.get("message") or "turn error"
                    )

                _EVENT_HANDLERS = {
                    "message.start": _on_start,
                    "message.delta": _on_delta,
                    "message.complete": _on_complete,
                    "error": _on_error,
                }
                handler = _EVENT_HANDLERS.get(ptype)
                if handler is not None:
                    handler()

            record = {
                "timestamp_utc": sent_wall,
                "lane": lane_id,
                "round": round_id,
                "session_id": sid,
                "submit_ack_ms": round((ack_at - sent) * 1000.0, 3) if ack_at else None,
                "message_start_ms": round((started_at - sent) * 1000.0, 3)
                if started_at
                else None,
                "first_delta_ms": round((first_delta_at - sent) * 1000.0, 3)
                if first_delta_at
                else None,
                "complete_ms": round((completed_at - sent) * 1000.0, 3)
                if completed_at
                else None,
                "delta_count": delta_count,
                "error": error,
                "submit_perf": sent,
                "complete_perf": completed_at,
            }
            records.append(record)
            if error:
                summary["errors"].append(f"round {round_id}: {error}")
                # Continue remaining rounds so phase CSV keeps filling under load;
                # a single timeout must not abort sibling lanes at the barrier.
            else:
                summary["rounds"] += 1
    except Exception as exc:  # health: allow BLE001 -- load harness records lane failure; siblings continue
        summary["errors"].append(str(exc))
    finally:
        if cli is not None:
            cli.close()
        lane_summaries.append(summary)


def interrupt_trial(port: int, token: str, turn_spec: dict[str, Any]) -> dict[str, Any]:
    cli = WSClient(port, token)
    try:
        created = cli.rpc(
            "session.create", {"cols": 80, "source": "pr5-interrupt-trial"}, timeout=30
        )
        sid = str(
            ((created.get("result") or {}).get("session_id"))
            or ((created.get("result") or {}).get("id"))
            or ""
        )
        if not sid:
            return {"ok": False, "error": f"session.create failed: {created}"}
        submitted_at = time.perf_counter()
        cli.rpc(
            "prompt.submit",
            {"session_id": sid, "text": json.dumps(turn_spec, sort_keys=True)},
            timeout=30,
        )
        first = wait_turn_event(cli, sid, {"message.delta", "error"}, timeout=5)
        if payload_type(first) == "error":
            return {"ok": False, "error": "turn errored before interrupt"}
        interrupt_sent = time.perf_counter()
        response = cli.rpc("session.interrupt", {"session_id": sid}, timeout=5)
        response_at = time.perf_counter()
        deadline = time.perf_counter() + 5
        while time.perf_counter() < deadline:
            try:
                info = cli.rpc("session.info", {"session_id": sid}, timeout=2)
            except Exception:  # health: allow BLE001 -- interrupt poll retries until deadline
                time.sleep(0.05)
                continue
            running = bool((info.get("result") or {}).get("running"))
            if not running:
                return {
                    "ok": True,
                    "session_id": sid,
                    "interrupt_rpc_ms": round(
                        (response_at - interrupt_sent) * 1000.0, 3
                    ),
                    "idle_after_interrupt_ms": round(
                        (time.perf_counter() - interrupt_sent) * 1000.0, 3
                    ),
                    "response": response.get("result"),
                    "turn_elapsed_before_interrupt_ms": round(
                        (interrupt_sent - submitted_at) * 1000.0, 3
                    ),
                }
            time.sleep(0.05)
        return {
            "ok": False,
            "error": "session remained running after interrupt",
            "response": response,
        }
    finally:
        cli.close()


def clean_record(record: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in record.items() if not k.endswith("_perf")}


def probe_loop_until(
    port: int,
    token: str,
    stop_event: threading.Event,
    ws_samples: list[float],
    rest_samples: list[float],
) -> None:
    probe_ws: WSClient | None = None
    try:
        probe_ws = WSClient(port, token)
    except Exception:  # health: allow BLE001 -- REST-only probing continues when WS connect fails
        probe_ws = None
    rest_url = f"http://127.0.0.1:{port}/api/status"
    next_tick = time.monotonic()
    while not stop_event.is_set():
        if probe_ws is not None:
            started = time.perf_counter()
            try:
                probe_ws.rpc("session.list", {"limit": 20}, timeout=5)
            finally:
                ws_samples.append((time.perf_counter() - started) * 1000.0)
        started = time.perf_counter()
        try:
            with urllib.request.urlopen(rest_url, timeout=5) as response:
                response.read()
        finally:
            rest_samples.append((time.perf_counter() - started) * 1000.0)
        next_tick += 0.5
        stop_event.wait(max(0.0, next_tick - time.monotonic()))
    if probe_ws is not None:
        probe_ws.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json-out", type=Path, required=True)
    parser.add_argument("--csv-out", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=10)
    args = parser.parse_args()

    port = free_port()
    import secrets

    token = secrets.token_urlsafe(24)
    parent = Path(
        tempfile.mkdtemp(
            prefix="pr5-loaded-trial-", dir=str(Path.home() / ".hermes/cache/scratch")
        )
    )
    home = parent / "hermes-home"
    seed_scratch_home(home, isolation="on", heartbeat_secs=15, respawn_max=3)
    phase_csv = parent / "dashboard-phases.csv"
    os.environ["HERMES_DASHBOARD_PHASE_CSV"] = str(phase_csv)
    turn_spec = {
        "duration_s": 1.5,
        "delta_interval_s": 0.05,
        "tokens_per_delta": 64,
        "chunk": 5000,
    }
    interrupt_spec = {
        "duration_s": 8.0,
        "delta_interval_s": 0.05,
        "tokens_per_delta": 64,
        "chunk": 5000,
    }

    result: dict[str, Any] = {
        "timestamp_utc": utc_now(),
        "head": os.popen(f"git -C {REPO_ROOT} rev-parse HEAD").read().strip(),
        "concurrency": 3,
        "rounds_per_lane": args.rounds,
        "expected_samples": 3 * args.rounds,
        "turn_spec": turn_spec,
    }

    try:
        with ScratchDashboard(
            home=home,
            port=port,
            isolation="on",
            env_extra={
                "HERMES_DASHBOARD_SESSION_TOKEN": token,
                "HERMES_DISABLE_PLUGINS": "1",
                "HERMES_DISABLE_LAZY_INSTALLS": "0",
                "PATH": os.environ.get("PATH", ""),
                "HERMES_SKIP_UPDATE_CHECK": "1",
                "HERMES_DASHBOARD_PHASE_CSV": str(phase_csv),
            },
        ) as dash:
            actual_port = dash.actual_port
            result["port"] = actual_port
            warmup_serving(actual_port, token, rounds=3)

            records: list[dict[str, Any]] = []
            lane_summaries: list[dict[str, Any]] = []
            barrier = threading.Barrier(3)
            probe_stop = threading.Event()
            ws_samples: list[float] = []
            rest_samples: list[float] = []
            probe = threading.Thread(
                target=probe_loop_until,
                args=(actual_port, token, probe_stop, ws_samples, rest_samples),
                daemon=True,
            )
            probe.start()
            with ThreadPoolExecutor(max_workers=3) as pool:
                futures = [
                    pool.submit(
                        drive_lane,
                        lane_id,
                        actual_port,
                        token,
                        barrier,
                        args.rounds,
                        turn_spec,
                        records,
                        lane_summaries,
                    )
                    for lane_id in range(3)
                ]
                # Per-turn wait is up to ~45s; continuing after a timeout can use the
                # full budget every round, so the pool join must outlast that.
                for future in futures:
                    future.result(timeout=max(180, args.rounds * 50))
            probe_stop.set()
            probe.join(timeout=2)

            first = [
                float(r["first_delta_ms"])
                for r in records
                if r.get("first_delta_ms") is not None
            ]
            ack = [
                float(r["submit_ack_ms"])
                for r in records
                if r.get("submit_ack_ms") is not None
            ]
            starts = [
                float(r["message_start_ms"])
                for r in records
                if r.get("message_start_ms") is not None
            ]
            errors = [r["error"] for r in records if r.get("error")]
            round_skews: list[float] = []
            overlap_rounds = 0
            for round_id in range(args.rounds):
                rr = [r for r in records if r["round"] == round_id]
                if len(rr) == 3:
                    submits = [float(r["submit_perf"]) for r in rr]
                    round_skews.append((max(submits) - min(submits)) * 1000.0)
                    completes = [
                        r["complete_perf"]
                        for r in rr
                        if r.get("complete_perf") is not None
                    ]
                    if len(completes) == 3 and max(submits) < min(
                        float(v) for v in completes
                    ):
                        overlap_rounds += 1

            interrupt = interrupt_trial(actual_port, token, interrupt_spec)
            stream_ok = len(first) == 3 * args.rounds and all(
                int(r.get("delta_count") or 0) >= 5 for r in records
            )
            first_stat = summarize(first)
            ack_stat = summarize(ack)
            start_stat = summarize(starts)
            ws_stat = summarize(ws_samples)
            rest_stat = summarize(rest_samples)
            max_skew = max(round_skews) if round_skews else 0.0
            safety_ok = (
                actual_port > 0
                and not errors
                and not any(s.get("errors") for s in lane_summaries)
            )
            load_ok = (
                len(records) == 3 * args.rounds
                and len(lane_summaries) == 3
                and all(s.get("rounds") == args.rounds for s in lane_summaries)
                and overlap_rounds == args.rounds
                and max_skew <= 250.0
            )
            latency_ok = (
                first_stat["p50_ms"] <= 300.0
                and first_stat["p95_ms"] < 1000.0
                and first_stat["p99_ms"] < 1500.0
                and first_stat["max_ms"] < 2000.0
            )
            serving_ok = (
                len(ws_samples) >= 10
                and len(rest_samples) >= 10
                and ws_stat["p99_ms"] < 1000.0
                and rest_stat["p99_ms"] < 1000.0
                and not any(v >= 1000.0 for v in ws_samples + rest_samples)
                and dash.stall_log_count == 0
            )
            verdict = (
                "PASS"
                if safety_ok
                and load_ok
                and stream_ok
                and latency_ok
                and serving_ok
                and interrupt.get("ok")
                else "FAIL"
            )
            result.update(
                {
                    "verdict": verdict,
                    "safety_ok": safety_ok,
                    "load_ok": load_ok,
                    "streaming_ok": stream_ok,
                    "latency_ok": latency_ok,
                    "serving_ok": serving_ok,
                    "samples": len(records),
                    "missing_first_delta": 3 * args.rounds - len(first),
                    "first_delta": first_stat,
                    "submit_ack": ack_stat,
                    "message_start": start_stat,
                    "ws_probe": ws_stat,
                    "rest_probe": rest_stat,
                    "event_loop_stall_log_lines": dash.stall_log_count,
                    "max_submit_skew_ms": round(max_skew, 3),
                    "overlap_rounds": overlap_rounds,
                    "lane_summaries": lane_summaries,
                    "interrupt": interrupt,
                    "errors": errors,
                    "records": [
                        clean_record(r)
                        for r in sorted(records, key=lambda x: (x["round"], x["lane"]))
                    ],
                }
            )
            # Let parent + child async phase writers drain before summarizing.
            time.sleep(0.75)
            if phase_csv.exists():
                from hermes_cli.observability.dashboard_phase_samples import (
                    flush_phase_samples,
                    summarize_first_queue,
                )

                flush_phase_samples(1.0)
                phase_summary = summarize_first_queue(phase_csv)
                result["phase_csv"] = str(phase_csv)
                result["phase_summary"] = phase_summary
                result["phase_prestart"] = {
                    "first": phase_summary.get("first_prestart_segment"),
                    "dominant": phase_summary.get("dominant_prestart_segment"),
                }
                result["phase_rest"] = {
                    "first": phase_summary.get("first_rest_segment"),
                    "dominant": phase_summary.get("dominant_rest_segment"),
                    "client_probe": rest_stat,
                }
                # Server-side REST work vs client-observed probe: residual ≈ scheduling/network.
                rest_phases = {
                    k: v
                    for k, v in (phase_summary.get("phases") or {}).items()
                    if k.startswith("rest_status:")
                }
                if rest_phases:
                    server_p95_sum = sum(
                        float(v["p95_ms"]) for v in rest_phases.values()
                    )
                    result["phase_rest"]["server_phase_p95_sum_ms"] = round(
                        server_p95_sum, 3
                    )
                    result["phase_rest"]["client_minus_server_p95_ms"] = round(
                        float(rest_stat.get("p95_ms") or 0.0) - server_p95_sum, 3
                    )
                kept_phase = (
                    Path.home()
                    / ".hermes/cache/scratch"
                    / f"pr5-phases-{int(time.time())}.csv"
                )
                kept_phase.write_bytes(phase_csv.read_bytes())
                result["phase_csv_kept"] = str(kept_phase)
                kept_json = kept_phase.with_suffix(".summary.json")
                kept_json.write_text(
                    json.dumps(
                        {
                            "phase_summary": phase_summary,
                            "phase_prestart": result["phase_prestart"],
                            "phase_rest": result["phase_rest"],
                            "first_delta": first_stat,
                            "message_start": start_stat,
                            "rest_probe": rest_stat,
                        },
                        indent=2,
                        sort_keys=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                os.chmod(kept_json, 0o600)
                result["phase_summary_kept"] = str(kept_json)
    finally:
        shutil.rmtree(parent, ignore_errors=True)

    args.json_out.parent.mkdir(parents=True, exist_ok=True)
    args.json_out.write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    with args.csv_out.open("w", newline="", encoding="utf-8") as handle:
        fields = [
            "timestamp_utc",
            "lane",
            "round",
            "session_id",
            "submit_ack_ms",
            "message_start_ms",
            "first_delta_ms",
            "complete_ms",
            "delta_count",
            "error",
        ]
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for record in result.get("records", []):
            writer.writerow({field: record.get(field) for field in fields})
    os.chmod(args.json_out, 0o600)
    os.chmod(args.csv_out, 0o600)
    print(
        json.dumps(
            {k: v for k, v in result.items() if k != "records"},
            indent=2,
            sort_keys=True,
        )
    )
    return 0 if result.get("verdict") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
