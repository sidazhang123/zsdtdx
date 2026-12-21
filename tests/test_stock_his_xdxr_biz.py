"""离线核对股票历史事件的代码范围、分组和明细字典。用模拟客户端隔离网络与协议解析。"""

import json
from unittest.mock import Mock

import pytest

from zsdtdx.biz.stock_his_xdxr import fetch_stock_his_xdxr


_CAPITAL = ("qianzongguben", "houzongguben", "panqianliutong", "panhouliutong")
_VALUES = (
    "fenhong",
    "songzhuangu",
    "peigu",
    "peigujia",
    *_CAPITAL,
    "issue_price",
    "issue_shares_wan",
    "suogu",
    "xingquanjia",
    "fenshu",
)


def _event(code, category, name, date="2018-12-28", **values):
    """输入类别与适用字段，构造一条模拟解析结果，其他数值均为空。"""
    row = dict.fromkeys(_VALUES)
    row.update(code=code, date=date, category=category, name=name)
    row.update(values)
    return row


def test_full_market_preserves_same_day_events_and_original_values():
    """全市场沿标准码表顺序请求，空组不补行，同一天的股本和转增不能互相覆盖。"""
    client = Mock()
    stocks = [(1, "600399"), (2, "920001"), (0, "000001")]
    client.get_std_stock_targets.return_value = stocks
    transfer = 5.170000076293945
    client.get_stock_his_xdxr_groups.return_value = iter(
        [
            (
                1,
                "600399",
                [
                    _event(
                        "600399",
                        9,
                        "转配股上市",
                        qianzongguben=130000,
                        houzongguben=197210,
                        panqianliutong=130000,
                        panhouliutong=197210,
                    ),
                    _event("600399", 15, "转增股本", songzhuangu=transfer),
                ],
            ),
            (2, "920001", []),
            (
                0,
                "000001",
                [
                    _event(
                        "000001",
                        1,
                        "除权除息",
                        date="2099-02-01",
                        fenhong=1.5,
                        peigu=0,
                        peigujia=0,
                        songzhuangu=2,
                    ),
                ],
            ),
        ]
    )
    rows = fetch_stock_his_xdxr(client)
    client.get_std_stock_targets.assert_called_once_with()
    client.get_stock_his_xdxr_groups.assert_called_once_with(stocks)
    assert isinstance(rows, list)
    assert all(isinstance(row, dict) for row in rows)
    assert all(
        row.keys() == {"code", "date", "category", "name", *_VALUES} for row in rows
    )
    assert json.loads(json.dumps(rows, allow_nan=False)) == rows
    assert [(r["code"], r["date"], r["category"], r["name"]) for r in rows] == [
        ("600399", "2018-12-28", 9, "转配股上市"),
        ("600399", "2018-12-28", 15, "转增股本"),
        ("000001", "2099-02-01", 1, "除权除息"),
    ]
    assert [rows[0][key] for key in _CAPITAL] == [130000, 197210, 130000, 197210]
    assert all(row[key] is None for row in rows[1:] for key in _CAPITAL)
    assert rows[1]["songzhuangu"] == transfer
    assert rows[2]["fenhong"] == 1.5 and rows[2]["songzhuangu"] == 2
    assert rows[2]["peigu"] == rows[2]["peigujia"] == 0
    assert rows[0]["fenhong"] is None


def test_explicit_codes_deduplicate_before_fetch_without_catalog():
    """指定证券兼容前缀，保留首次出现顺序，逐条保留增发、股本及其他事件。"""
    client = Mock()
    client.get_stock_his_xdxr_groups.return_value = [
        (
            2,
            "920001",
            [_event("920001", 6, "增发新股", issue_price=8.45, issue_shares_wan=30000)],
        ),
        (
            1,
            "600000",
            [
                _event(
                    "600000",
                    8,
                    "增发新股上市",
                    qianzongguben=361500,
                    houzongguben=391500,
                    panqianliutong=60000,
                    panhouliutong=90000,
                )
            ],
        ),
        (
            0,
            "000001",
            [
                _event("000001", 11, "扩缩股", suogu=0.5),
                _event("000001", 13, "送认购权证", xingquanjia=5.5, fenshu=1.5),
                _event("000001", 99, "99"),
            ],
        ),
    ]
    codes = (" BJ.920001 ", "sh.600000", "920001", "sz.000001", "600000")
    rows = fetch_stock_his_xdxr(client, codes)
    client.get_std_stock_targets.assert_not_called()
    client.get_stock_his_xdxr_groups.assert_called_once_with(
        [(2, "920001"), (1, "600000"), (0, "000001")]
    )
    assert [row["category"] for row in rows] == [6, 8, 11, 13, 99]
    assert rows[0]["issue_price"] == 8.45 and rows[0]["issue_shares_wan"] == 30000
    assert [rows[1][key] for key in _CAPITAL] == [361500, 391500, 60000, 90000]
    assert rows[2]["suogu"] == 0.5
    assert rows[3]["xingquanjia"] == 5.5 and rows[3]["fenshu"] == 1.5
    assert all(rows[4][key] is None for key in _VALUES)


def test_single_code_no_events_returns_empty_list():
    """指定单个无事件的股票，返回空列表。"""
    client = Mock()
    client.get_stock_his_xdxr_groups.return_value = [(0, "000001", [])]
    rows = fetch_stock_his_xdxr(client, "000001")
    client.get_stock_his_xdxr_groups.assert_called_once_with([(0, "000001")])
    assert rows == []


@pytest.mark.parametrize(
    "codes", [[], "", ["000001", "sh.000001"], "hk.00700", "510050", "３００００１"]
)
def test_invalid_code_does_not_fall_back_to_full_market(codes):
    """空序列、市场不合和非 A 股票号段在发起请求之前报错。"""
    client = Mock()
    with pytest.raises(ValueError):
        fetch_stock_his_xdxr(client, codes)
    assert not client.mock_calls


@pytest.mark.parametrize("codes", [600000, b"600000", [None], {"600000"}])
def test_invalid_code_type(codes):
    """非字符串或无序集合不隐式转码。"""
    with pytest.raises(TypeError):
        fetch_stock_his_xdxr(Mock(), codes)


def test_empty_catalog_is_not_an_empty_history():
    """全市场码表不可用时显式报错，不返回空事件列表。"""
    client = Mock()
    client.get_std_stock_targets.return_value = []
    with pytest.raises(RuntimeError, match="码表"):
        fetch_stock_his_xdxr(client)
    client.get_stock_his_xdxr_groups.assert_not_called()


@pytest.mark.parametrize(
    "groups",
    [
        [],
        [(1, "600000", []), (1, "600000", [])],
        [(0, "600000", [])],
        [(1, "600001", [])],
    ],
)
def test_incomplete_or_misplaced_group_is_an_error(groups):
    """缺组、多组、市场或代码不符均不能产生看似有效的结果。"""
    client = Mock()
    client.get_stock_his_xdxr_groups.return_value = iter(groups)
    with pytest.raises(RuntimeError, match="分组"):
        fetch_stock_his_xdxr(client, ["600000"])
