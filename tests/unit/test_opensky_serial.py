"""Tests for the direct OpenSky serial request (utils/opensky_serial.py) and its use in the OpenSky aggregator."""

import socket
import struct
import threading
import time
from unittest.mock import MagicMock, patch

import pytest

from utils.opensky_serial import MAX_USERNAME_BYTES, SerialRequestError, frame, request_serial

LENGTHS = {0x35: 4, 0x37: 24, 0x41: 16, 0x42: 0, 0x43: 40}


def unstuff_frames(data: bytes) -> list[tuple[int, bytes]]:
    """Decode client frames the way the ingestion server does (DefaultBeastDecoder)."""
    raw = bytearray()
    i = 0
    while i < len(data):
        if data[i] == 0x1A and i + 1 < len(data) and data[i + 1] == 0x1A:
            raw.append(0x1A)
            i += 2
        elif data[i] == 0x1A:
            raw.append(0x1A)  # frame start marker, kept as a separator
            raw.append(0x100 - 1)  # placeholder that cannot be confused with payload: removed below
            i += 1
        else:
            raw.append(data[i])
            i += 1
    frames = []
    j = 0
    while j < len(raw):
        assert raw[j] == 0x1A and raw[j + 1] == 0xFF, f"out of sync at {j}: {bytes(raw[j:j + 8]).hex()}"
        ftype = raw[j + 2]
        n = LENGTHS[ftype]
        frames.append((ftype, bytes(raw[j + 3 : j + 3 + n])))
        j += 3 + n
    return frames


class FakeCollector:
    """Accepts one connection, answers a serial request with `serial` (or `reply`), records what it got."""

    def __init__(self, serial=-1407999999, reply=None, close_after_request=False, silent=False):
        self.serial = serial
        self.reply = reply
        self.close_after_request = close_after_request
        self.silent = silent
        self.received = b""
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(1)
        self.port = self.sock.getsockname()[1]
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self):
        try:
            self._session()
        except OSError:
            pass  # the client hung up, which some tests do on purpose

    def _session(self):
        conn, _ = self.sock.accept()
        conn.settimeout(5)
        with conn:
            while b"\x1a\x42" not in self.received:
                chunk = conn.recv(1024)
                if not chunk:
                    return
                self.received += chunk
            if self.close_after_request:
                return
            if self.silent:
                time.sleep(2)
                return
            conn.sendall(self.reply if self.reply is not None else struct.pack(">HHi", 5, 8, self.serial))
            try:
                while True:
                    chunk = conn.recv(1024)
                    if not chunk:
                        break
                    self.received += chunk
            except socket.timeout:
                pass

    def frames(self):
        self.thread.join(timeout=5)
        self.sock.close()
        return unstuff_frames(self.received)


def run(fake, user="alice", **kw):
    kw.setdefault("settle", 0.05)
    kw.setdefault("timeout", 3)
    return request_serial(user, host="127.0.0.1", port=fake.port, **kw)


def test_frame_stuffs_escape_bytes():
    assert frame(0x35, b"\x01\x1a\x02") == b"\x1a\x35\x01\x1a\x1a\x02"
    assert frame(0x42) == b"\x1a\x42"


def test_request_registers_serial_position_and_username():
    fake = FakeCollector(serial=-1407982270)
    assert run(fake, lat="47.3808", lon="8.5332", alt_m="410") == -1407982270
    frames = fake.frames()
    assert [t for t, _ in frames] == [0x41, 0x42, 0x35, 0x37, 0x43]
    assert struct.unpack(">iiii", frames[0][1]) == (5, 0, 0, 0)
    assert struct.unpack(">i", frames[2][1]) == (-1407982270,)
    assert struct.unpack(">ddd", frames[3][1]) == (47.3808, 8.5332, 410.0)
    assert frames[4][1] == b"alice".ljust(40, b"\0")


def test_serial_with_escape_bytes_round_trips():
    serial = struct.unpack(">i", b"\xab\x1a\x1a\x1a")[0]
    fake = FakeCollector(serial=serial)
    assert run(fake, lat=1, lon=2, alt_m=3) == serial
    frames = fake.frames()
    assert struct.unpack(">i", frames[2][1]) == (serial,)


def test_position_is_skipped_when_unknown():
    fake = FakeCollector()
    run(fake, lat="", lon=None, alt_m="x")
    assert [t for t, _ in fake.frames()] == [0x41, 0x42, 0x35, 0x43]


def test_out_of_range_position_is_skipped():
    fake = FakeCollector()
    run(fake, lat=95, lon=8, alt_m=400)
    assert 0x37 not in [t for t, _ in fake.frames()]


@pytest.mark.parametrize("user", ["", "x" * (MAX_USERNAME_BYTES + 1)])
def test_username_the_protocol_cannot_carry_is_rejected_before_connecting(user):
    with patch("socket.create_connection") as conn:
        with pytest.raises(ValueError):
            request_serial(user)
        conn.assert_not_called()


def test_username_of_exactly_40_bytes_is_accepted():
    fake = FakeCollector()
    run(fake, user="u" * MAX_USERNAME_BYTES)
    assert fake.frames()[-1][1] == b"u" * MAX_USERNAME_BYTES


def test_unexpected_reply_is_an_error():
    fake = FakeCollector(reply=struct.pack(">HHi", 3, 8, 1))
    with pytest.raises(SerialRequestError):
        run(fake)


def test_serial_zero_is_an_error():
    fake = FakeCollector(serial=0)
    with pytest.raises(SerialRequestError):
        run(fake)


def test_closed_connection_is_an_error():
    fake = FakeCollector(close_after_request=True)
    with pytest.raises(SerialRequestError):
        run(fake)


def test_no_reply_times_out():
    fake = FakeCollector(silent=True)
    start = time.monotonic()
    with pytest.raises(OSError):  # socket.timeout is an OSError
        run(fake, timeout=0.5)
    assert time.monotonic() - start < 2


def test_connection_refused_is_an_os_error():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    with pytest.raises(OSError):
        request_serial("alice", host="127.0.0.1", port=port, timeout=1, settle=0)


# --- the aggregator ---------------------------------------------------------------------------


@pytest.fixture
def opensky():
    from utils.other_aggregators import OpenSky

    store = {}

    def env_by_tags(tags):
        env = MagicMock()
        key = tuple(tags)
        env.list_get.side_effect = lambda i: store.get((key, i), "")
        env.list_set.side_effect = lambda i, v: store.__setitem__((key, i), v)
        return env

    agg = OpenSky(MagicMock())
    agg._d = MagicMock()
    agg._d.env_by_tags.side_effect = env_by_tags
    OpenSky._recent_serials.clear()
    with patch("utils.other_aggregators.flash"):
        yield agg, store
    OpenSky._recent_serials.clear()


def test_activate_requests_and_stores_serial(opensky):
    agg, store = opensky
    with patch("utils.other_aggregators.request_serial", return_value=-1407999001) as req:
        assert agg._activate("::alice", 0) is True
    req.assert_called_once()
    assert store[(("opensky", "key"), 0)] == "-1407999001"
    assert store[(("opensky", "user"), 0)] == "alice"


def test_activate_with_serial_does_not_request(opensky):
    agg, store = opensky
    with patch("utils.other_aggregators.request_serial") as req:
        assert agg._activate("-1408000000::alice", 0) is True
    req.assert_not_called()
    assert store[(("opensky", "key"), 0)] == "-1408000000"


def test_double_click_gets_one_serial(opensky):
    agg, store = opensky
    calls = []

    def slow_request(user, *a, **k):
        calls.append(user)
        time.sleep(0.3)
        return -1407999001 - len(calls) + 1

    results = []
    with patch("utils.other_aggregators.request_serial", side_effect=slow_request):
        threads = [threading.Thread(target=lambda: results.append(agg._activate("::alice", 0))) for _ in range(2)]
        threads[0].start()
        time.sleep(0.05)
        threads[1].start()
        for t in threads:
            t.join()
    assert results == [True, True]
    assert calls == ["alice"]
    assert store[(("opensky", "key"), 0)] == "-1407999001"


def test_new_request_after_the_reuse_window_gets_a_new_serial(opensky):
    agg, store = opensky
    with patch("utils.other_aggregators.request_serial", side_effect=[-1407999001, -1407999002]) as req:
        agg._activate("::alice", 0)
        with patch.object(type(agg), "REUSE_WINDOW", 0.0):
            agg._activate("::alice", 0)
    assert req.call_count == 2
    assert store[(("opensky", "key"), 0)] == "-1407999002"


def test_other_site_or_user_gets_its_own_serial(opensky):
    agg, _ = opensky
    with patch("utils.other_aggregators.request_serial", side_effect=[-1, -2, -3]) as req:
        agg._activate("::alice", 0)
        agg._activate("::alice", 1)
        agg._activate("::bob", 0)
    assert req.call_count == 3


@pytest.mark.parametrize(
    "exc", [OSError("timed out"), SerialRequestError("closed"), ValueError("too long")], ids=["network", "server", "user"]
)
def test_failed_request_stores_nothing(opensky, exc):
    agg, store = opensky
    with patch("utils.other_aggregators.request_serial", side_effect=exc):
        assert agg._activate("::alice", 0) is False
    assert (("opensky", "key"), 0) not in store
    assert not agg._recent_serials


def test_invalid_username_is_rejected_without_request(opensky):
    agg, _ = opensky
    with patch("utils.other_aggregators.request_serial") as req:
        assert agg._activate("::bad$name", 0) is False
    req.assert_not_called()
