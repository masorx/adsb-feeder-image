"""Request a new OpenSky serial number directly from the OpenSky collector.

This speaks the small part of the OpenSky feeder protocol that the OpenSky daemon (openskyd) uses
when it has no serial yet, so no feeder container has to be started for it:

    client: 1a 41 <type, major, minor, release: 4 x int32 BE>    device type and version
    client: 1a 42                                                 serial request
    server: 00 05 00 08 <serial: int32 BE>                        reply (not byte-stuffed)
    client: 1a 35 <serial: int32 BE>                              identify with the new serial
    client: 1a 37 <lat, lon, alt: 3 x float64 BE>                 position (optional)
    client: 1a 43 <username: 40 bytes, NUL padded>                username

Client frames are Beast frames: 0x1a starts a frame, and a 0x1a byte inside a payload is sent twice.
Sending the serial and the username registers the serial with the server and links it to the
OpenSky account; until that happens the server would issue the same number to the next request.
"""

import math
import socket
import struct
import time
from typing import Optional

COLLECTOR_HOST = "collector.opensky-network.org"
COLLECTOR_PORT = 10004
MAX_USERNAME_BYTES = 40  # fixed size of the username frame

_ESC = 0x1A
_DEVICE_ID = 0x41
_SERIAL_REQUEST = 0x42
_SERIAL = 0x35
_POSITION = 0x37
_USERNAME = 0x43
_TYPE_DUMP1090_FEEDER = 5
_REPLY_SERIAL = 5


class SerialRequestError(Exception):
    """The OpenSky server did not provide a usable serial number."""


def frame(frame_type: int, payload: bytes = b"") -> bytes:
    """One byte-stuffed Beast frame."""
    return bytes([_ESC, frame_type]) + payload.replace(b"\x1a", b"\x1a\x1a")


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise SerialRequestError("the OpenSky server closed the connection without a serial number")
        data += chunk
    return data


def _position(lat: object, lon: object, alt: object) -> Optional[bytes]:
    try:
        values = (float(lat), float(lon), float(alt))  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    if not all(math.isfinite(v) for v in values) or abs(values[0]) > 90 or abs(values[1]) > 180:
        return None
    return struct.pack(">ddd", *values)


def request_serial(
    username: str,
    lat: object = None,
    lon: object = None,
    alt_m: object = None,
    host: str = COLLECTOR_HOST,
    port: int = COLLECTOR_PORT,
    timeout: float = 20.0,
    settle: float = 2.0,
) -> int:
    """Ask the OpenSky server for a new serial and register it for `username`.

    Returns the serial. Raises ValueError for a username the protocol cannot carry,
    SerialRequestError if the server gives no usable answer, and OSError for network errors
    (DNS, connect, timeout). The server limits how many serials one address can get
    (a burst of 10, then one per hour); a refused request gets no reply and times out.
    """
    name = username.encode("utf-8")
    if not name or len(name) > MAX_USERNAME_BYTES:
        raise ValueError(f"OpenSky usernames used by feeders must be 1-{MAX_USERNAME_BYTES} bytes long")
    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall(frame(_DEVICE_ID, struct.pack(">iiii", _TYPE_DUMP1090_FEEDER, 0, 0, 0)) + frame(_SERIAL_REQUEST))
        reply_type, reply_len = struct.unpack(">HH", _recv_exact(sock, 4))
        if reply_type != _REPLY_SERIAL or reply_len != 8:
            raise SerialRequestError(f"unexpected reply from the OpenSky server (type {reply_type}, length {reply_len})")
        (serial,) = struct.unpack(">i", _recv_exact(sock, 4))
        if serial == 0:
            raise SerialRequestError("the OpenSky server returned serial 0")
        identify = frame(_SERIAL, struct.pack(">i", serial))
        position = _position(lat, lon, alt_m)
        if position is not None:
            identify += frame(_POSITION, position)
        identify += frame(_USERNAME, name.ljust(MAX_USERNAME_BYTES, b"\0"))
        sock.sendall(identify)
        # the server links the serial to the account after an asynchronous username check
        time.sleep(settle)
    return serial
