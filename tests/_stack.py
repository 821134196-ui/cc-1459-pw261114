"""Shared helpers for the bridge unittest suite.

Every integration test spins up real loopback TCP servers (scripted old/new
stubs) plus a real :class:`~bridge.proxy.Proxy` on ephemeral ports and a
file-backed SQLite store in a temp directory.  Nothing here mocks the network
or the persistence layer.
"""
from __future__ import annotations

import asyncio
import sys
import tempfile
import unittest
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from bridge.ledger import ConnectionLedger
from bridge.new_backend import NewStub, NewStep
from bridge.old_backend import OldStub, OldStep
from bridge.protocol import recv_frame, send_frame
from bridge.proxy import Proxy, ProxyConfig


class AsyncTestCase(unittest.TestCase):
    """Run ``async def test_*`` methods on a plain :func:`asyncio.run` loop.

    ``unittest.IsolatedAsyncioTestCase`` hard-codes ``asyncio.Runner(debug=True)``;
    debug instrumentation inflates task-step latency by an order of magnitude on
    this host and distorts the sub-100 ms scripted receipt races that the
    cutover tests assert on (fast old terminals legitimately win the race under
    the debug slowdown).  The shipped artifact itself runs on a normal loop
    (``asyncio.run`` in ``run_demo.py`` / ``run_benchmark.py``), so the suite
    exercises the same timing regime.
    """

    def run(self, result: unittest.TestResult | None = None) -> unittest.TestResult:  # type: ignore[override]
        if result is None:
            result = self.defaultTestResult()
        result.startTest(self)
        try:
            method = getattr(self, self._testMethodName)
            if asyncio.iscoroutinefunction(method):
                asyncio.run(method())
            else:
                method()
        except self.failureException:
            result.addFailure(self, sys.exc_info())
        except unittest.SkipTest as exc:
            result.addSkip(self, str(exc))
        except Exception:  # noqa: BLE001 — report through the unittest result
            result.addError(self, sys.exc_info())
        else:
            result.addSuccess(self)
        finally:
            result.stopTest(self)
        return result


# Fast but non-flaky timing defaults for unit tests.  Scripted delays in tests
# are deliberately separated by well above scheduling jitter.
TEST_CFG_DEFAULTS: dict[str, Any] = {
    "old_accept_timeout": 2.0,
    "old_result_timeout": 1.0,
    "upstream_connect_timeout": 2.0,
    "new_call_timeout": 2.0,
    "front_wait_timeout": 10.0,
    "reconcile_interval": 0.01,
    "reconcile_max_delay": 0.05,
    "reconcile_deadline_s": 2.0,
    "reconcile_max_attempts": 100,
}


@dataclass
class Stack:
    tmp: Path
    db_path: Path
    ledger: ConnectionLedger
    old: OldStub
    new: NewStub
    proxy: Proxy
    old_port: int
    new_port: int
    front_port: int

    async def aclose(self, settle: float = 0.05) -> None:
        """Shut proxy then stubs; yield once so per-connection handler tasks exit."""
        await self.proxy.aclose()
        await self.old.aclose()
        await self.new.aclose()
        if settle:
            await asyncio.sleep(settle)


async def start_stack(
    *,
    old_script: dict[str, OldStep] | list[OldStep] | None = None,
    new_script: dict[str, NewStep] | list[NewStep] | None = None,
    old_default: OldStep | None = None,
    new_default: NewStep | None = None,
    cfg_overrides: dict[str, Any] | None = None,
    db_path: str | Path | None = None,
    ledger: ConnectionLedger | None = None,
) -> Stack:
    """Start a full proxy+stubs stack and return its handles."""
    tmp = Path(tempfile.mkdtemp(prefix="genbridge-test-"))
    if db_path is None:
        db_path = tmp / "correlations.db"
    db_path = Path(db_path)

    ledger = ledger or ConnectionLedger()
    old = OldStub(old_script, default_step=old_default)
    new = NewStub(new_script, default_step=new_default)
    old_port = await old.start()
    new_port = await new.start()

    cfg_kwargs = dict(TEST_CFG_DEFAULTS)
    if cfg_overrides:
        cfg_kwargs.update(cfg_overrides)
    cfg = ProxyConfig(
        old_host="127.0.0.1",
        new_host="127.0.0.1",
        old_port=old_port,
        new_port=new_port,
        db_path=str(db_path),
        recover_on_start=False,
        **cfg_kwargs,
    )
    proxy = Proxy(cfg, ledger=ledger)
    front_port = await proxy.start()
    return Stack(
        tmp=tmp,
        db_path=db_path,
        ledger=ledger,
        old=old,
        new=new,
        proxy=proxy,
        old_port=old_port,
        new_port=new_port,
        front_port=front_port,
    )


async def raw_frame_exchange(
    port: int,
    frames: list[dict[str, Any]],
    *,
    read_reply: bool = True,
    timeout: float = 2.0,
) -> dict[str, Any] | None:
    """Send pre-built frames over a raw connection and optionally read one reply."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        for frame in frames:
            await send_frame(writer, frame)
        if not read_reply:
            return None
        return await asyncio.wait_for(recv_frame(reader), timeout=timeout)
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass


async def raw_bytes_exchange(port: int, payload: bytes, *, read_reply: bool = True) -> bytes:
    """Send arbitrary bytes (e.g. a malformed frame) and return raw reply bytes."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(payload)
        await writer.drain()
        if not read_reply:
            return b""
        return await reader.read(4096)
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass
