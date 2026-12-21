"""离线重放除权数值区并检查多条事件的边界。日期和报文头由测试构造。"""

import struct

import pytest

from zsdtdx.parser.get_xdxr_info import GetXdXrInfo


_CAPITAL = ("panqianliutong", "qianzongguben", "panhouliutong", "houzongguben")


def _parse(*events):
    """输入日期、类别和 16 字节数值区，按给定顺序返回记录，支持空报文。"""
    body = struct.pack("<9xH", len(events))
    for date, category, payload in events:
        assert len(payload) == 16
        body += struct.pack("<8xIB", date, category) + payload
    return GetXdXrInfo(None).parseResponse(body)


@pytest.mark.parametrize(
    "date, raw, price, shares",
    [
        (20030103, "00000000333307410060ea4600000000", 8.45, 30000.0),
        (20020820, "00000000cdcc86411f01994500000000", 16.85, 4896.14),
    ],
)
def test_issue_terms_from_real_payloads(date, raw, price, shares):
    """浦发与伊利实盘增发记录只填发行字段，两个数值保持回包精度。"""
    payload = bytes.fromhex(raw)
    (row,) = _parse((date, 6, payload))
    assert row["issue_price"] == pytest.approx(price)
    assert row["issue_shares_wan"] == pytest.approx(shares)
    assert (
        struct.pack("<ff", row["issue_price"], row["issue_shares_wan"]) == payload[4:12]
    )
    assert all(row[k] is None for k in _CAPITAL)


def test_issue_does_not_replace_float_until_listing():
    """浦发真实连续事件中，增发日不应把 6 亿流通股替换为 3 亿新股。"""
    rows = _parse(
        (20020822, 2, bytes.fromhex("00401c47005a6b4800606a478083b048")),
        (20030103, 6, bytes.fromhex("00000000333307410060ea4600000000")),
        (20030120, 8, bytes.fromhex("00606a478083b04800c8af478029bf48")),
    )
    assert [r["panhouliutong"] for r in rows] == [60000, None, 90000]
    assert [r["day"] for r in rows] == [22, 3, 20]
    assert tuple(rows[2][k] for k in _CAPITAL) == (60000, 361500, 90000, 391500)
    assert rows[2]["issue_price"] is rows[2]["issue_shares_wan"] is None


def test_stock_capital_preserves_float32_and_zero():
    """小值、零与茅台真实股本按小端单精度直接读取，零与缺失分开。"""
    small, real = _parse(
        (20250101, 5, struct.pack("<4f", 0, 12, 50, 59)),
        (20260528, 5, bytes.fromhex("8395f4478395f4471428f4471428f447")),
    )
    assert tuple(small[k] for k in _CAPITAL) == (0, 12, 50, 59)
    assert real["panqianliutong"] == 125227.0234375
    assert real["panhouliutong"] == 125008.15625


def test_other_event_types_keep_their_own_fields():
    """混排分红、扩缩股和权证，确认无发行或股本字段串入。"""
    rows = _parse(
        *[(20260101, k, struct.pack("<4f", 1, 2, 3, 4)) for k in (1, 11, 12, 13, 14)]
    )
    assert tuple(
        rows[0][k] for k in ("fenhong", "peigujia", "songzhuangu", "peigu")
    ) == (1, 2, 3, 4)
    assert [r["suogu"] for r in rows] == [None, 3, 3, None, None]
    assert [(r["xingquanjia"], r["fenshu"]) for r in rows[3:]] == [(1, 3), (1, 3)]
    assert all(
        r[k] is None
        for r in rows
        for k in (*_CAPITAL, "issue_price", "issue_shares_wan")
    )
    assert _parse() == []
