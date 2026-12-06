"""Framing codec and response-envelope tests (real loopback sockets)."""
from __future__ import annotations

import asyncio
import struct
import unittest

from bridge.protocol import (
    C_BAD_REQUEST,
    FrameError,
    recv_frame,
    response,
    send_frame,
)

from tests._stack import AsyncTestCase


class ProtocolUnitTests(AsyncTestCase):
    async def test_frame_roundtrip_with_unicode_and_nested_data(self) -> None:
        payload = {"type": "RESP", "id": "c-1", "message": "中文结果 🎉", "data": {"n": 3}}
        server_received: dict | None = None

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            nonlocal server_received
            server_received = await recv_frame(reader)
            await send_frame(writer, payload)
            writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            await send_frame(writer, {"type": "REQ"})
            got = await recv_frame(reader)
            self.assertEqual(got, payload)
            writer.close()
            await writer.wait_closed()
        finally:
            server.close()
            await server.wait_closed()
        self.assertEqual(server_received, {"type": "REQ"})

    async def test_eof_before_frame_raises_eoferror(self) -> None:
        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            # Read nothing, close immediately.
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            with self.assertRaises(EOFError):
                await recv_frame(reader)
            writer.close()
        finally:
            server.close()
            await server.wait_closed()

    async def test_illegal_length_and_bad_json_raise_frame_error(self) -> None:
        async def server_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            data = await reader.read(64)
            writer.write(data)
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(server_conn, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            # length 0 is illegal
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(struct.pack(">I", 0))
            await writer.drain()
            # The echo server echoes; decode the frame ourselves.
            with self.assertRaises(FrameError):
                await recv_frame(reader)
            writer.close()

            # Declared length with non-JSON body.
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            body = b"not-json"
            writer.write(struct.pack(">I", len(body)) + body)
            await writer.drain()
            with self.assertRaises(FrameError):
                await recv_frame(reader)
            writer.close()
        finally:
            server.close()
            await server.wait_closed()

    def test_response_envelope_merges_extra_and_ids(self) -> None:
        msg = response(
            "c-9", outcome="in_doubt", code="OLD_SECOND_CONFIRM_TIMEOUT",
            message="未知", via="in-doubt", old_id="old-x",
            extra={"reconcile_id": "c-9", "fault": "timeout"},
        )
        self.assertEqual(msg["type"], "RESP")
        self.assertEqual(msg["id"], "c-9")
        self.assertEqual(msg["outcome"], "in_doubt")
        self.assertEqual(msg["code"], "OLD_SECOND_CONFIRM_TIMEOUT")
        self.assertEqual(msg["old_req_id"], "old-x")
        self.assertEqual(msg["reconcile_id"], "c-9")
        self.assertEqual(msg["fault"], "timeout")

    def test_bad_request_code_constant(self) -> None:
        self.assertEqual(C_BAD_REQUEST, "BAD_REQUEST")


if __name__ == "__main__":
    unittest.main()
