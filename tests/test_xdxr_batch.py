"""离线核验 0x000F 组包、分组边界与异常处理，不连接行情站。"""

import struct

import pytest

from zsdtdx.parser.base import ResponseRecvFails
from zsdtdx.parser.get_xdxr_info import GetXdXrInfoBatch

_STOCKS = [(0, "000001"), (1, "600399"), (2, "920001")]
_SZ, _SH, _BJ = b"\x00000001", b"\x01600399", b"\x02920001"
_DIVIDEND = struct.pack("<7sxIB4f", _SZ, 20160616, 1, 1.53, 0, 2, 0)
# 抚顺特钢同日的股本及转增记录，数值区保留原始浮点字节。
_CAPITAL = struct.pack("<7sxIB", _SH, 20181228, 9) + bytes.fromhex(
    "00e8fd4700e8fd478096404880964048"
)
_TRANSFER = struct.pack("<7sxIB", _SH, 20181228, 15) + bytes.fromhex(
    "0000000000000000a470a54000000000"
)


def _group(key, *events):
    """按指定证券及事件构造一个响应分组，支持零条事件。"""
    return struct.pack("<7sH", key, len(events)) + b"".join(events)


def _batch():
    """建立包含沪深京三只证券的解析器，仅组包，不发送。"""
    cmd = GetXdXrInfoBatch(None)
    cmd.setParams(_STOCKS)
    return cmd


def test_batch_request_matches_capture_layout():
    """核对双长度、命令、数量和证券顺序，以及抓包中的 200 项请求头。"""
    cmd = _batch()
    assert (
        cmd.send_pkg
        == bytes.fromhex("00 00 00 00 00 00 19 00 19 00 0f 00 03 00") + _SZ + _SH + _BJ
    )
    cmd.setParams([(0, f"{i:06}") for i in range(1, 201)])
    assert cmd.send_pkg[:14] == bytes.fromhex(
        "00 00 00 00 00 00 7c 05 7c 05 0f 00 c8 00"
    )
    assert len(cmd.send_pkg) == 1414


@pytest.mark.parametrize(
    "stocks",
    [
        [],
        [_STOCKS[0]] * 201,
        [(3, "000001")],
        [(0, "123")],
        [(0, "１２３４５６")],
        [(True, "600399")],
    ],
)
def test_invalid_request_rejected(stocks):
    """条数、市场和代码格式越界时拒绝组包，避免代码被截断或补零。"""
    with pytest.raises(ValueError):
        GetXdXrInfoBatch(None).setParams(stocks)


def test_declared_groups_preserve_order_zero_and_null():
    """同日两条事件按原顺序返回，空证券组占用一个响应名额。"""
    body = (
        b"\x03\x00"
        + _group(_SZ, _DIVIDEND)
        + _group(_SH, _CAPITAL, _TRANSFER)
        + _group(_BJ)
    )
    groups = _batch().parseResponse(body)
    assert [(m, c) for m, c, rows in groups] == _STOCKS
    (dividend,) = groups[0][2]
    assert dividend["fenhong"] == pytest.approx(1.53)
    assert dividend["peigu"] == 0 and dividend["houzongguben"] is None
    capital, transfer = groups[1][2]
    assert (capital["category"], transfer["category"]) == (9, 15)
    assert capital["houzongguben"] == 197210
    assert transfer["songzhuangu"] == pytest.approx(5.17)
    assert transfer["panhouliutong"] is None
    assert groups[2][2] == []


@pytest.mark.parametrize("tail", [b"", _group(_SH, _CAPITAL, _TRANSFER)])
def test_short_response_counts_only_declared_prefix(tail):
    """无尾组和附带下一组的短回包都只前进一组，续取后只出现一次上海证券。"""
    cmd = _batch()
    first = cmd.parseResponse(b"\x01\x00" + _group(_SZ) + tail)
    assert first == [(0, "000001", [])]
    cmd.setParams(_STOCKS[len(first) :])
    rest = cmd.parseResponse(
        b"\x02\x00" + _group(_SH, _CAPITAL, _TRANSFER) + _group(_BJ)
    )
    assert [(m, c) for m, c, _ in first + rest] == _STOCKS


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"\x00\x00",
        b"\x04\x00" + _group(_SZ) * 4,
        b"\x02\x00" + _group(_SZ),
        b"\x01\x00" + _group(_SZ, _DIVIDEND)[:-1],
        b"\x01\x00" + _group(_SH),
        b"\x01\x00" + _group(_SZ, _CAPITAL),
        b"\x01\x00" + _group(_SZ) + _group(_BJ),
        b"\x01\x00" + _group(_SZ) + _group(_SH) + _group(_BJ),
        b"\x01\x00" + _group(_SZ) + _group(_SH, _DIVIDEND),
        b"\x01\x00" + _group(_SZ) + _group(_SH, _CAPITAL)[:-1],
    ],
)
def test_malformed_response_cannot_advance(body):
    """拒绝零进展、截断、错位、跨证券事件以及损坏尾组，避免跳过请求项。"""
    with pytest.raises(ResponseRecvFails):
        _batch().parseResponse(body)


def test_invalid_event_date_rejected():
    """拒绝不存在的日期，不把后续事件错配到其他交易日。"""
    event = struct.pack("<7sxIB4f", _SZ, 20250229, 5, 0, 0, 1, 1)
    with pytest.raises(ResponseRecvFails, match="20250229"):
        _batch().parseResponse(b"\x01\x00" + _group(_SZ, event))
