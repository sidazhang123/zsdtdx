"""协议帧按长度收发：短读拼包、未压缩与 zlib 包体。"""

import struct
import zlib
from types import SimpleNamespace

from tests.manual import _probe_hq
from zsdtdx.engine.unified_client import PersistentFailoverPool
from zsdtdx.net.exhq import TdxExHq_API
from zsdtdx.net.hq import TdxHq_API
from zsdtdx.parser.base import (
    BaseParser,
    ResponseHeaderRecvFails,
    ResponseRecvFails,
)


class _FragSocket:
    """每次最多交出 1 字节，用来模拟 TCP 短读。"""

    def __init__(self, incoming: bytes):
        self._incoming = incoming
        self._pos = 0
        self.sent = b""
        self.send_pkg_num = 0
        self.send_pkg_bytes = 0
        self.recv_pkg_num = 0
        self.recv_pkg_bytes = 0
        self.last_api_send_bytes = 0
        self.last_api_recv_bytes = 0
        self.first_pkg_send_time = None

    def shutdown(self, _how):
        """离线套接字无待关闭的读写通道。"""

    def close(self):
        """离线套接字无需释放操作系统资源。"""

    def sendall(self, data: bytes) -> None:
        self.sent += bytes(data)

    def recv(self, size: int) -> bytes:
        if self._pos >= len(self._incoming) or size <= 0:
            return b""
        take = min(1, int(size), len(self._incoming) - self._pos)
        chunk = self._incoming[self._pos : self._pos + take]
        self._pos += take
        return chunk


class _EchoParser(BaseParser):
    def parseResponse(self, body_buf):
        return bytes(body_buf)


def _frame(body: bytes, *, unzipsize: int | None = None) -> bytes:
    unzip = len(body) if unzipsize is None else int(unzipsize)
    head = struct.pack("<IIIHH", 1, 2, 3, len(body), unzip)
    return head + body


def test_fragmented_plain_body_roundtrip():
    payload = b"kline-page-plain"
    sock = _FragSocket(_frame(payload))
    parser = _EchoParser(sock)
    parser.send_pkg = b"\x01\x02req"
    assert parser.call_api() == payload
    assert sock.sent == b"\x01\x02req"
    assert sock.send_pkg_bytes == len(parser.send_pkg)
    assert sock.recv_pkg_bytes == 16 + len(payload)


def test_fragmented_zlib_body_roundtrip():
    plain = b"kline-page-zip" * 20
    packed = zlib.compress(plain)
    sock = _FragSocket(_frame(packed, unzipsize=len(plain)))
    parser = _EchoParser(sock)
    parser.send_pkg = b"req"
    assert parser.call_api() == plain


def test_short_header_raises_header_error():
    sock = _FragSocket(b"\x00" * 4)
    parser = _EchoParser(sock)
    parser.send_pkg = b"req"
    try:
        parser.call_api()
    except ResponseHeaderRecvFails:
        return
    raise AssertionError("短包头应抛 ResponseHeaderRecvFails")


def test_short_body_raises_recv_error():
    head = struct.pack("<IIIHH", 1, 2, 3, 10, 10)
    sock = _FragSocket(head + b"abc")
    parser = _EchoParser(sock)
    parser.send_pkg = b"req"
    try:
        parser.call_api()
    except ResponseRecvFails:
        return
    raise AssertionError("包体未读满应抛 ResponseRecvFails")


class _HistoryTransactionRequest(_EchoParser):
    """历史逐笔请求样本，仅验证组包及套接字实际发送的字节。"""

    def setParams(self, market, code, start, count, date):
        """将股票代码和交易日写入请求，交易日可传十进制字符串。"""
        if isinstance(code, str):
            code = code.encode("utf-8")
        header = bytes.fromhex("0c 01 30 01 00 01 12 00 12 00 b5 0f")
        self.send_pkg = header + struct.pack(
            "<IH6sHH", int(date), market, code, start, count
        )


def test_history_transaction_string_date_is_packed_as_integer():
    """传入字符串日期，验证请求包和实际发送的日期字段。"""
    sock = _FragSocket(_frame(b"ok"))
    parser = _HistoryTransactionRequest(sock)
    parser.setParams(0, "000001", 0, 10, "20261008")
    packed_date = struct.unpack_from("<I", parser.send_pkg, 12)[0]
    assert packed_date == 20261008
    assert parser.call_api() == b"ok"
    assert sock.sent == parser.send_pkg


def test_probe_protocols_are_local_to_probe_connections(monkeypatch):
    """脚本用独立连接池按名称查找协议，换站后仍可发包，生产 API 保持隔离。"""
    hosts = [("first", 7709), ("second", 7709)]
    pool = PersistentFailoverPool("standard", TdxHq_API, hosts, 1)
    connected = []

    def probe_client(*, separate_instance):
        """模拟独立上下文的入口，保留真实连接池和连接选择行为。"""
        assert separate_instance
        return SimpleNamespace(
            std_pool=pool, preconnect_on_enter=False, close=pool.close
        )

    def connect(api, host, port, time_out):
        """按站点准备合成回包，避免访问外部行情服务。"""
        connected.append(host)
        if host == "first":
            responses = _frame(b"payload") + _frame(struct.pack("<H", 1234))
        else:
            responses = _frame(bytes(4))
        api.client = _FragSocket(responses)
        return True

    monkeypatch.setattr(_probe_hq, "get_client", probe_client)
    monkeypatch.setattr(_probe_hq.ProbeHqAPI, "connect", connect)
    with _probe_hq.get_probe_client() as client:
        assert client.std_pool.call("send_raw_pkg", b"req") == b"payload"
        assert client.std_pool.call("get_security_count", 0) == 1234
        assert client.std_pool.connect_thread_to_host(*hosts[1])
        assert client.std_pool.call("get_security_quotes", [(0, "000001")]) == []
    assert connected == ["first", "second"]
    for name in ("send_raw_pkg", "get_security_count", "get_security_quotes"):
        assert not hasattr(TdxHq_API, name)

    extended = _probe_hq.ProbeExHqAPI(raise_exception=True)
    extended.client = _FragSocket(_frame(bytes(19) + struct.pack("<I", 70001)))
    with extended:
        assert extended.get_instrument_count() == 70001
    assert not hasattr(TdxExHq_API, "get_instrument_count")
