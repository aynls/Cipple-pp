"""Cipple++ frame codec.

Frame = int32 BE length (bytes after the length) + uint8 type + 16-byte UUID + fields.
Strings are uint64 BE length + raw bytes. Integers are big-endian.
"""

from __future__ import annotations

import socket
import struct
import time
import uuid
from dataclasses import dataclass

MAX_FRAME = 16 * 1024 * 1024

HEARTBEAT_REQUEST = 0
HEARTBEAT_RESPONSE = 1
DELETE_REQUEST = 4
DELETE_RESPONSE = 5
GET_REQUEST = 6
GET_RESPONSE = 7
PUT_REQUEST = 8
PUT_RESPONSE = 9
SUBSCRIBE_REQUEST = 10
SUBSCRIBE_RESPONSE = 11
SUBSCRIBED = 1
SUBSCRIPTION_LIMIT = 2
SUBSCRIPTION_BUSY = 3
SUBSCRIPTION_KEY_TOO_LONG = 4
UNSUBSCRIBE_REQUEST = 12
UNSUBSCRIBE_RESPONSE = 13
DISPATCH_REQUEST = 16
DISPATCH_RESPONSE = 17
RETRY_RESPONSE = 18


class ProtocolError(Exception):
    pass


def _u64(value: int) -> bytes:
    return struct.pack(">Q", value)


def _i64(value: int) -> bytes:
    return struct.pack(">q", value)


def _str(value: bytes) -> bytes:
    return _u64(len(value)) + value


def frame(msg_type: int, msg_id: uuid.UUID, fields: bytes = b"") -> bytes:
    body = bytes([msg_type]) + msg_id.bytes + fields
    if not 0 < len(body) <= MAX_FRAME:
        raise ProtocolError(f"frame length {len(body)} is outside the candidate limit")
    return struct.pack(">i", len(body)) + body


class Reader:
    def __init__(self, data: bytes):
        self.data = data
        self.pos = 0

    def remaining(self) -> int:
        return len(self.data) - self.pos

    def take(self, size: int) -> bytes:
        if size < 0 or self.remaining() < size:
            raise ProtocolError("truncated field")
        chunk = self.data[self.pos: self.pos + size]
        self.pos += size
        return chunk

    def u8(self) -> int:
        return self.take(1)[0]

    def i32(self) -> int:
        return struct.unpack(">i", self.take(4))[0]

    def i64(self) -> int:
        return struct.unpack(">q", self.take(8))[0]

    def blob(self) -> bytes:
        length = struct.unpack(">Q", self.take(8))[0]
        if length > MAX_FRAME:
            raise ProtocolError("string length exceeds frame limit")
        return self.take(length)

    def text(self) -> str:
        return self.blob().decode("utf-8", "surrogateescape")

    def uid(self) -> uuid.UUID:
        return uuid.UUID(bytes=self.take(16))


def decode_body(body: bytes) -> tuple[int, uuid.UUID, Reader]:
    if len(body) < 17:
        raise ProtocolError("frame body is shorter than type and uuid")
    return body[0], uuid.UUID(bytes=body[1:17]), Reader(body[17:])


def write_id(issued_ms: int | None = None) -> uuid.UUID:
    """Build UUIDv7 even when Python predates uuid.uuid7()."""
    if issued_ms is None:
        issued_ms = time.time_ns() // 1_000_000
    raw = bytearray(uuid.uuid4().bytes)
    raw[:6] = issued_ms.to_bytes(6, "big")
    raw[6] = 0x70 | (raw[6] & 0x0F)
    return uuid.UUID(bytes=bytes(raw))


def put_request(msg_id: uuid.UUID, application: bytes, key: bytes, value: bytes, *, expected: int = -1) -> bytes:
    return frame(PUT_REQUEST, msg_id, _str(application) + _str(key) + _str(value) + _i64(expected))


def delete_request(msg_id: uuid.UUID, application: bytes, key: bytes, *, expected: int = -1) -> bytes:
    return frame(DELETE_REQUEST, msg_id, _str(application) + _str(key) + _i64(expected))


def get_request(msg_id: uuid.UUID, application: bytes, key: bytes) -> bytes:
    return frame(GET_REQUEST, msg_id, _str(application) + _str(key))


def subscribe_request(
        msg_id: uuid.UUID,
        application: bytes,
        key: bytes,
        *,
        known: tuple[int, int] | None = None,
) -> bytes:
    observed, modified = (-1, 0) if known is None else known
    return frame(SUBSCRIBE_REQUEST, msg_id, _str(application) + _str(key) + _i64(observed) + _i64(modified))


def unsubscribe_request(msg_id: uuid.UUID, application: bytes, key: bytes) -> bytes:
    return frame(UNSUBSCRIBE_REQUEST, msg_id, _str(application) + _str(key))


def dispatch_response(msg_id: uuid.UUID, success: bool) -> bytes:
    return frame(DISPATCH_RESPONSE, msg_id, bytes([1 if success else 0]))


@dataclass
class State:
    application: bytes
    key: bytes
    observed: int
    modified: int
    value: bytes | None


def decode_state(reader: Reader) -> State:
    application, key = reader.blob(), reader.blob()
    observed, modified = reader.i64(), reader.i64()
    if not 0 <= modified <= observed:
        raise ProtocolError("invalid configuration revision")
    return State(application, key, observed, modified, reader.blob() if modified else None)


@dataclass
class Dispatch:
    uuid: uuid.UUID
    state: State


def decode_dispatch(body: bytes) -> Dispatch:
    msg_type, msg_id, reader = decode_body(body)
    if msg_type != DISPATCH_REQUEST:
        raise ProtocolError(f"expected dispatch, got type {msg_type}")
    state = decode_state(reader)
    if reader.remaining():
        raise ProtocolError("trailing bytes in dispatch")
    return Dispatch(msg_id, state)


def decode_get(body: bytes) -> State:
    msg_type, _msg_id, reader = decode_body(body)
    if msg_type != GET_RESPONSE:
        raise ProtocolError(f"expected get response, got type {msg_type}")
    state = decode_state(reader)
    if reader.remaining():
        raise ProtocolError("trailing bytes in get response")
    return state


@dataclass(frozen=True)
class WriteResult:
    status: int
    revision: int


def decode_write(body: bytes, expected: int) -> WriteResult:
    kind, _msg_id, reader = decode_body(body)
    if kind != expected or kind not in (PUT_RESPONSE, DELETE_RESPONSE):
        raise ProtocolError(f"expected write response {expected}, got {kind}")
    status, revision = reader.u8(), reader.i64()
    if status not in range(6) or revision < 0 or (revision > 0) != (status == 1) or reader.remaining():
        raise ProtocolError(f"invalid write result ({status}, {revision})")
    return WriteResult(status, revision)


def decode_subscribe(body: bytes) -> int:
    kind, _, reader = decode_body(body)
    if kind != SUBSCRIBE_RESPONSE:
        raise ProtocolError(f"expected subscription response, got {kind}")
    status = reader.u8()
    if status not in (SUBSCRIBED, SUBSCRIPTION_LIMIT, SUBSCRIPTION_BUSY, SUBSCRIPTION_KEY_TOO_LONG) or reader.remaining():
        raise ProtocolError(f"invalid subscription result {status}")
    return status


def decode_bool_response(body: bytes, expected: int) -> bool:
    msg_type, _msg_id, reader = decode_body(body)
    if msg_type != expected:
        raise ProtocolError(f"expected type {expected}, got {msg_type}")
    flag = reader.u8()
    if flag > 1 or reader.remaining():
        raise ProtocolError("invalid bool response")
    return flag == 1


def decode_retry(body: bytes, request_id: uuid.UUID) -> None:
    msg_type, msg_id, reader = decode_body(body)
    if msg_type != RETRY_RESPONSE or msg_id != request_id or reader.remaining():
        raise ProtocolError(f"expected retry for {request_id}, got type {msg_type} for {msg_id}")


class Conn:
    def __init__(self, host: str, port: int, timeout: float = 5.0):
        self.sock = socket.create_connection((host, port), timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""
        self.timeout = timeout

    def close(self) -> None:
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()

    def send(self, raw: bytes) -> None:
        self.sock.sendall(raw)

    def read_frame(self, timeout: float | None = None) -> bytes:
        self.sock.settimeout(self.timeout if timeout is None else timeout)
        while len(self.buf) < 4:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed before a frame header")
            self.buf += chunk
        length = struct.unpack(">i", self.buf[:4])[0]
        if length <= 0 or length > MAX_FRAME:
            raise ProtocolError(f"invalid frame length {length}")
        need = 4 + length
        while len(self.buf) < need:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed inside a frame")
            self.buf += chunk
        body = self.buf[4:need]
        self.buf = self.buf[need:]
        return body

    def request(self, raw: bytes, timeout: float | None = None) -> bytes:
        self.send(raw)
        return self.read_frame(timeout)
