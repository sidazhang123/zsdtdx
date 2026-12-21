"""离线重放除权数值区并检查多条事件的边界。日期和报文头由测试构造。"""

import struct

import pytest

from zsdtdx.parser.get_xdxr_info import GetXdXrInfoBatch


_CAPITAL = ("panqianliutong", "qianzongguben", "panhouliutong", "houzongguben")


def _parse(*events):
    """输入日期、类别和 16 字节数值区，按给定顺序返回记录，支持空报文。"""
    key = b"\x01600000"
    body = struct.pack("<H7sH", 1, key, len(events))
    for date, category, payload in events:
        assert len(payload) == 16
        body += struct.pack("<7sxIB", key, date, category) + payload
    return GetXdXrInfoBatch(None).parseResponse(body)[0][2]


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
    assert [r["date"] for r in rows] == ["2002-08-22", "2003-01-03", "2003-01-20"]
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


@pytest.mark.parametrize(
    "date, capital, transfer, shares, per_ten",
    [
        (
            20181228,
            "00e8fd4700e8fd478096404880964048",
            "0000000000000000a470a54000000000",
            197210,
            5.17,
        ),
        (
            20251229,
            "e1950147c5211e47a6bf1047c5219e47",
            "00000000000000000000204100000000",
            37055.6484375,
            10,
        ),
    ],
)
def test_transfer_does_not_overwrite_same_day_capital(
    date, capital, transfer, shares, per_ten
):
    """重放抚顺特钢和张家界的同日 9、15，转增比例不能成为最新流通股本。"""
    rows = _parse(
        (date, 9, bytes.fromhex(capital)), (date, 15, bytes.fromhex(transfer))
    )
    assert [r["category"] for r in rows] == [9, 15]
    assert [r["panhouliutong"] for r in rows if r["panhouliutong"] is not None] == [
        shares
    ]
    assert rows[0]["songzhuangu"] is None
    assert rows[1]["name"] == "转增股本"
    assert rows[1]["songzhuangu"] == pytest.approx(per_ten)
    assert all(rows[1][k] is None for k in _CAPITAL)


def test_standalone_transfer_keeps_ratio_without_a_capital_snapshot():
    """600817 的转增与实际股本变动相隔一天，单独返回时也须保留每十股转增数。"""
    (row,) = _parse((20120730, 15, bytes.fromhex("00000000000000000000204000000000")))
    assert row["songzhuangu"] == 2.5
    assert all(
        row[k] is None
        for k in (*_CAPITAL, "issue_price", "issue_shares_wan", "suogu", "fenhong")
    )


@pytest.mark.parametrize("category", [2, 3, 5, 7, 8, 9, 10])
def test_verified_capital_categories_keep_all_four_values(category):
    """每个股本类别使用四个可区分的数值，保留合法零及原字段次序。"""
    values = (0, 1234.5, 789.25, 1320)
    (row,) = _parse((20260101, category, struct.pack("<4f", *values)))
    assert tuple(row[k] for k in _CAPITAL) == values
    assert row["songzhuangu"] is None


def test_unknown_events_keep_metadata_but_never_invent_share_counts():
    """沙河股份的全零类别 4 与未定义类别都保留事件，后续记录仍能正常解析。"""
    rows = _parse(
        (20070630, 4, bytes(16)),
        (20070701, 255, struct.pack("<4f", 1, 2, 3, 4)),
        (20070711, 1, struct.pack("<4f", 0.06, 0, 0, 0)),
    )
    assert [(r["date"], r["category"]) for r in rows] == [
        ("2007-06-30", 4),
        ("2007-07-01", 255),
        ("2007-07-11", 1),
    ]
    assert all(row[k] is None for row in rows[:2] for k in _CAPITAL)
    assert rows[2]["fenhong"] == pytest.approx(0.06)
