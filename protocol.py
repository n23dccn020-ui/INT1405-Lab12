import base64
import json
import struct

from config import MAX_FRAME


class Error(Exception):
    pass


def encode(data):
    return base64.b64encode(data).decode("ascii")


def decode(data):
    if not isinstance(data, str):
        raise Error("INVALID_DATA")
    try:
        return base64.b64decode(data, validate=True)
    except ValueError:
        raise Error("INVALID_BASE64") from None


def frame(message):
    body = json.dumps(message, ensure_ascii=False, allow_nan=False).encode()
    if not 0 < len(body) <= MAX_FRAME:
        raise Error("INVALID_LENGTH")
    return struct.pack("!I", len(body)) + body


def recv_exact(sock, size):
    # TCP có thể chia nhỏ cả header lẫn payload.
    buf = bytearray()
    while len(buf) < size:
        part = sock.recv(size - len(buf))
        if not part:
            raise EOFError("DISCONNECTED")
        buf.extend(part)
    return bytes(buf)


def receive(sock):
    size, = struct.unpack("!I", recv_exact(sock, 4))
    if not 0 < size <= MAX_FRAME:
        raise Error("INVALID_LENGTH")
    try:
        obj = json.loads(recv_exact(sock, size).decode("utf-8"))
        if isinstance(obj, dict):
            return obj
    except (ValueError, RecursionError):
        pass
    raise Error("INVALID_JSON")
