"""Opt-in dashboard phase samples record hops and identify the first queueing segment."""

from pathlib import Path

from hermes_cli.observability.dashboard_phase_samples import (
    PhaseTrace,
    RestStatusTrace,
    append_phase,
    flush_phase_samples,
    record_rpc_hop,
    summarize_first_queue,
)


def _flush():
    flush_phase_samples(1.0)


def test_record_rpc_hop_and_summarize_first_queue(tmp_path, monkeypatch):
    path = tmp_path / "phases.csv"
    monkeypatch.setenv("HERMES_DASHBOARD_PHASE_CSV", str(path))

    emit = 1_000_000_000
    read = emit + 25_000_000  # 25ms pipe
    publish = read + 120_000_000  # 120ms parent→ws
    record_rpc_hop(
        session_id="s1",
        event_type="message.delta",
        emit_wall_ns=emit,
        parent_read_wall_ns=read,
        ws_publish_wall_ns=publish,
        request_id="req1",
        turn_id="turn1",
    )
    append_phase(kind="rest_status", phase="config_version", duration_ms=3.0)
    append_phase(kind="rest_status", phase="advisory_pressure", duration_ms=40.0)
    _flush()

    assert path.exists()
    summary = summarize_first_queue(path)
    assert summary["phases"]["rpc_hop:parent_read"]["p50_ms"] == 25.0
    assert summary["phases"]["rpc_hop:ws_publish"]["p50_ms"] == 120.0
    # First hop whose p50 exceeds the 5ms floor in path order.
    assert summary["first_queueing_segment"]["phase"] == "rpc_hop:parent_read"
    assert summary["dominant_rest_segment"]["phase"] == "rest_status:advisory_pressure"


def test_append_phase_is_noop_without_opt_in(tmp_path, monkeypatch):
    monkeypatch.delenv("HERMES_DASHBOARD_PHASE_CSV", raising=False)
    assert append_phase(kind="rest_status", phase="gateway", duration_ms=1.0) is None
    assert not (tmp_path / "phases.csv").exists()
    trace = PhaseTrace("child_prestart", session_id="s", request_id="r", turn_id="t")
    assert not trace.active
    trace.mark("session_ready")
    assert not (tmp_path / "phases.csv").exists()


def test_prestart_and_rest_segments_prefer_path_order(tmp_path, monkeypatch):
    path = tmp_path / "phases.csv"
    monkeypatch.setenv("HERMES_DASHBOARD_PHASE_CSV", str(path))

    append_phase(
        kind="admission",
        phase="pipe_write",
        duration_ms=2.0,
        session_id="s1",
        request_id="r1",
        turn_id="t1",
    )
    append_phase(
        kind="child_prestart",
        phase="session_ready",
        duration_ms=80.0,
        session_id="s1",
        request_id="r1",
        turn_id="t1",
    )
    append_phase(
        kind="child_prestart",
        phase="admit_prompt",
        duration_ms=12.0,
        session_id="s1",
        request_id="r1",
        turn_id="t1",
    )
    append_phase(kind="rest_status", phase="accept_to_handler", duration_ms=1.0)
    append_phase(kind="rest_status", phase="gateway", duration_ms=55.0)
    append_phase(kind="rest_status", phase="advisory_pressure", duration_ms=9.0)
    _flush()

    summary = summarize_first_queue(path)
    assert summary["first_prestart_segment"]["phase"] == "child_prestart:session_ready"
    assert (
        summary["dominant_prestart_segment"]["phase"] == "child_prestart:session_ready"
    )
    assert summary["first_rest_segment"]["phase"] == "rest_status:gateway"
    assert summary["dominant_rest_segment"]["phase"] == "rest_status:gateway"
    assert summary["first_queueing_segment"]["phase"] == "child_prestart:session_ready"


def test_phase_trace_records_correlation_ids(tmp_path, monkeypatch):
    path = tmp_path / "phases.csv"
    monkeypatch.setenv("HERMES_DASHBOARD_PHASE_CSV", str(path))
    trace = PhaseTrace(
        "child_prestart", session_id="sid-a", request_id="req-a", turn_id="turn-a"
    )
    assert trace.active
    trace.mark("turn_handler_entry")
    trace.mark_absolute("pipe_read", duration_ms=4.5, detail="since_admit_wall")
    _flush()
    text = path.read_text(encoding="utf-8")
    assert "sid-a" in text and "req-a" in text and "turn-a" in text
    assert "pipe_read" in text


def test_rest_status_trace_kind(tmp_path, monkeypatch):
    path = tmp_path / "phases.csv"
    monkeypatch.setenv("HERMES_DASHBOARD_PHASE_CSV", str(path))
    RestStatusTrace(request_id="rest-1").mark("config_version")
    _flush()
    rows = path.read_text(encoding="utf-8").strip().splitlines()
    assert rows[0].startswith("timestamp_utc,")
    assert "rest_status" in rows[1]
    assert "rest-1" in rows[1]
