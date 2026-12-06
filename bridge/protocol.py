"""Length-prefixed JSON framing and protocol constants.

Every TCP leg (client<->proxy, proxy<->old, proxy<->new) uses the same
trivial framing: ``[4-byte big-endian unsigned length][UTF-8 JSON]``.
Keeping one framing makes the stub backends and the proxy share a codec and
makes every connection in the measurement a real socket connection.
"""
from __future__ import annotations

import asyncio
import json
import struct
from typing import Any

MAX_FRAME_BYTES = 32 * 1024 * 1024
_LENGTH_PACKER = struct.Struct(">I")


class FrameError(Exception):
    """A frame could not be encoded or decoded."""


# ---------------------------------------------------------------- message types

# Front leg: clients talk the modern single-request / single-terminal-response
# shape to the proxy (the proxy hides the old two-confirmation exchange).
T_REQ = "REQ"
T_RESP = "RESP"
T_STATUS_REQ = "STATUS_REQ"
T_STATUS_RESP = "STATUS_RESP"

# Old backend (generation 1): two confirmations.
T_SUBMIT = "SUBMIT"   # proxy -> old : submit a request
T_ACCEPT = "ACCEPT"   # old -> proxy : first confirmation, durably accepted
T_RESULT = "RESULT"   # old -> proxy : second confirmation, terminal state
T_QUERY = "QUERY"     # proxy -> old : out-of-band status lookup by old_id
T_STATE = "STATE"     # old -> proxy : status answer

# New backend (generation 2): exactly one final result.
T_CALL = "CALL"
T_FINAL = "FINAL"

# ---------------------------------------------------------------- outcomes

OUT_OK = "ok"
OUT_ERROR = "error"
OUT_IN_DOUBT = "in_doubt"

# ---------------------------------------------------------------- answer codes

# Client-facing terminal codes.  The code space deliberately separates the
# three things the design requires us to distinguish: a backend terminal, a
# proxy-side timeout and a transport disconnect.
C_OK_OLD = "OK_OLD_SECOND_CONFIRM"
C_ERR_OLD = "OLD_TERMINAL_ERROR"
C_OK_NEW = "OK_NEW_FINAL"
C_ERR_NEW = "NEW_FINAL_ERROR"
C_OK_HANDOFF = "OK_NEW_HANDOFF"
C_OK_RESUME = "OK_NEW_RESUME"
C_OK_RECOVERED = "OK_OLD_RECOVERED"
C_OK_REPLAY = "OK_PERSISTED_REPLAY"
C_OLD_TIMEOUT_DOUBT = "OLD_SECOND_CONFIRM_TIMEOUT"
C_OLD_DISCONNECT_DOUBT = "OLD_CONNECTION_DISCONNECTED"
C_NEW_TIMEOUT_DOUBT = "NEW_FINAL_TIMEOUT"
C_NEW_DISCONNECT_DOUBT = "NEW_CONNECTION_DISCONNECTED"
C_HANDOFF_FAILED_DOUBT = "HANDOFF_FAILED_OUTCOME_UNKNOWN"
C_BAD_REQUEST = "BAD_REQUEST"
C_PROXY_WAIT_TIMEOUT = "PROXY_WAIT_TIMEOUT"
C_INTERNAL = "PROXY_INTERNAL_ERROR"
C_OLD_UNAVAILABLE = "OLD_BACKEND_UNAVAILABLE"
C_STATUS = "STATUS"


async def send_frame(writer: asyncio.StreamWriter, message: dict[str, Any]) -> None:
    payload = json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(payload) > MAX_FRAME_BYTES:
        raise FrameError(f"frame payload too large: {len(payload)} bytes")
    writer.write(_LENGTH_PACKER.pack(len(payload)) + payload)
    await writer.drain()


async def recv_frame(reader: asyncio.StreamReader) -> dict[str, Any]:
    try:
        header = await reader.readexactly(4)
    except asyncio.IncompleteReadError as exc:
        if exc.partial:
            raise FrameError("truncated frame header") from exc
        raise EOFError("peer closed the connection before a frame") from exc
    (length,) = _LENGTH_PACKER.unpack(header)
    if length == 0 or length > MAX_FRAME_BYTES:
        raise FrameError(f"illegal frame length {length}")
    try:
        body = await reader.readexactly(length)
    except asyncio.IncompleteReadError as exc:
        raise FrameError("truncated frame body") from exc
    try:
        message = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FrameError(f"frame payload is not valid JSON: {exc}") from exc
    if not isinstance(message, dict):
        raise FrameError("frame payload is not a JSON object")
    return message


def response(
    request_id: str | None,
    *,
    outcome: str,
    code: str,
    message: str = "",
    data: dict[str, Any] | None = None,
    via: str | None = None,
    old_id: str | None = None,
    new_id: str | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a front-leg RESP envelope (exactly one terminal answer per REQ)."""
    msg: dict[str, Any] = {
        "type": T_RESP,
        "id": request_id,
        "outcome": outcome,
        "code": code,
        "message": message,
    }
    if data is not None:
        msg["data"] = data
    if via is not None:
        msg["via"] = via
    if old_id is not None:
        msg["old_req_id"] = old_id
    if new_id is not None:
        msg["new_req_id"] = new_id
    if extra:
        msg.update(extra)
    return msg
