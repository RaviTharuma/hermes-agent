"""Tests for the optional systemd event-loop watchdog protocol."""

from __future__ import annotations

import asyncio
import socket
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.platforms("linux")


# abstract (NUL-prefixed) AF_UNIX names are a Linux kernel feature
def test_notify_supports_systemd_abstract_socket(monkeypatch):
    name = "\0hermes-test-notify"
    receiver = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    receiver.bind(name)
    receiver.settimeout(1.0)
    monkeypatch.setenv("NOTIFY_SOCKET", "@hermes-test-notify")

    try:
        from gateway.systemd_notify import notify

        assert notify("WATCHDOG=1") is True
        assert receiver.recv(4096) == b"WATCHDOG=1"
    finally:
        receiver.close()


def test_notify_uses_nonblocking_datagram_send(monkeypatch):
    calls: list[object] = []

    class _Sender:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def setblocking(self, value):
            calls.append(("setblocking", value))

        def connect(self, address):
            calls.append(("connect", address))

        def send(self, payload):
            calls.append(("send", payload))

    import gateway.systemd_notify as notify_mod

    monkeypatch.setenv("NOTIFY_SOCKET", "/tmp/hermes-test-notify")
    monkeypatch.setattr(notify_mod.socket, "socket", lambda *_args: _Sender())

    assert notify_mod.notify("READY=1") is True
    assert calls[0] == ("setblocking", False)


@pytest.mark.asyncio
async def test_watchdog_sends_ready_heartbeat_and_stopping(monkeypatch):
    calls: list[str] = []
    monkeypatch.setenv("NOTIFY_SOCKET", "/tmp/hermes-test-notify")
    monkeypatch.setenv("WATCHDOG_USEC", "20000")

    import gateway.systemd_notify as notify_mod

    monkeypatch.setattr(
        notify_mod, "notify", lambda message: calls.append(message) or True
    )
    watchdog = notify_mod.SystemdWatchdog(lag_tolerance_seconds=1.0)

    assert watchdog.start() is True
    assert watchdog.ready("Gateway running") is True
    await asyncio.sleep(0.04)
    await watchdog.stop()

    assert any(message.startswith("READY=1") for message in calls)
    assert "WATCHDOG=1" in calls
    assert calls[-1] == "STOPPING=1"
    assert watchdog.unhealthy is False




async def _feed_times(monkeypatch, *, deadline: float, stalls: list[float]) -> list[float]:
    """Run the watchdog for five deadlines on a controlled clock; wake-up N comes ``stalls[N]`` seconds late."""
    import gateway.systemd_notify as notify_mod

    now = 0.0
    fed_at: list[float] = []

    async def sleep(delay: float) -> None:
        nonlocal now
        now += delay + (stalls.pop(0) if stalls else 0.0)
        if now > 5 * deadline:
            raise asyncio.CancelledError

    clock = SimpleNamespace(time=lambda: now)
    monkeypatch.setattr(
        notify_mod, "asyncio", SimpleNamespace(**{**vars(asyncio), "sleep": sleep, "get_running_loop": lambda: clock})
    )
    monkeypatch.setattr(notify_mod, "notify", lambda message: "WATCHDOG=1" in message and fed_at.append(now))
    monkeypatch.setenv("NOTIFY_SOCKET", "/tmp/hermes-test-notify")
    monkeypatch.setenv("WATCHDOG_USEC", str(int(deadline * 1e6)))
    watchdog = notify_mod.SystemdWatchdog()
    assert watchdog.start() is True
    await watchdog.task
    return fed_at


@pytest.mark.asyncio
async def test_stall_shorter_than_the_deadline_keeps_the_service_alive(monkeypatch):
    """systemd aborts when two heartbeats are more than WATCHDOG_USEC apart. A loop that stalled once and
    recovered in time must be fed again, as systemd would otherwise kill a healthy process."""
    deadline = 100.0

    fed_at = await _feed_times(monkeypatch, deadline=deadline, stalls=[0.0, 49.0])

    gaps = [later - earlier for earlier, later in zip([0.0, *fed_at], [*fed_at, 5 * deadline])]
    assert max(gaps) < deadline, gaps


@pytest.mark.asyncio
async def test_loop_that_stays_late_is_never_fed(monkeypatch):
    assert await _feed_times(monkeypatch, deadline=100.0, stalls=[30.0] * 50) == []
