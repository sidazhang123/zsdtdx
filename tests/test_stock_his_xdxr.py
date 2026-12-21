"""离线验证历史除权股本从公开入口到标准协议的调用、续取和故障处理。"""

import struct
from contextlib import nullcontext
from unittest.mock import Mock, call

import pytest

import zsdtdx
from zsdtdx import UnifiedTdxClient, simple_api
from zsdtdx.net.hq import TdxHq_API
from zsdtdx.parser.get_xdxr_info import GetXdXrInfoBatch


@pytest.fixture
def client(monkeypatch):
    """提供带模拟标准连接池的上下文客户端，禁止读取网络码表。"""
    client = object.__new__(UnifiedTdxClient)
    client.std_pool = Mock()
    client.std_pool.host_scope.return_value = nullcontext()
    client._runtime_failures = []
    client.ensure_code_catalog = Mock()
    monkeypatch.setattr(UnifiedTdxClient, "_CONTEXT_STACK", [client])
    return client


def test_public_full_market_and_short_response(client, monkeypatch):
    """全市场仅从标准码表选股，首包尾组由下一包确认，空组也须推进。"""
    assert "get_stock_his_xdxr" in zsdtdx.__all__
    assert "get_stock_his_xdxr" in simple_api.__all__
    assert zsdtdx.get_stock_his_xdxr is simple_api.get_stock_his_xdxr
    client._std_catalog_records = [
        {"market": 2, "code": "920001"},
        {"market": 1, "code": "600399"},
        {"market": "0", "code": "000001"},
        {"market": 1, "code": "000001"},  # 上证指数
        {"market": 1, "code": "510050"},
        {"market": None, "code": "600000"},
        {"market": 1, "code": "600399"},
    ]
    stocks = [(0, "000001"), (1, "600399"), (2, "920001")]
    first, second, third = [
        struct.pack("<B6s", m, c.encode("ascii")) for m, c in stocks
    ]
    event = struct.Struct("<7sxIB4f")
    sh = second + b"\x01\x00" + event.pack(second, 20181228, 15, 0, 0, 5.17, 0)
    bj = third + b"\x01\x00" + event.pack(third, 20250521, 1, 1, 0, 0, 0)
    replies = iter([b"\x01\x00" + first + b"\x00\x00" + sh, b"\x02\x00" + sh + bj])
    api = TdxHq_API(raise_exception=True)
    monkeypatch.setattr(
        GetXdXrInfoBatch, "_call_api", lambda cmd: cmd.parseResponse(next(replies))
    )
    client.std_pool.call.side_effect = lambda method, page, **kw: getattr(api, method)(
        page
    )
    rows = zsdtdx.get_stock_his_xdxr()
    client.ensure_code_catalog.assert_called_once_with(need_std=True)
    assert client.std_pool.host_scope.call_args_list == [call("szshbj")] * 2
    assert client.std_pool.call.call_args_list == [
        call("get_xdxr_info_batch", stocks, allow_none=True),
        call("get_xdxr_info_batch", stocks[1:], allow_none=True),
    ]
    assert type(rows) is list and all(type(row) is dict for row in rows)
    assert [(r["code"], r["date"], r["category"]) for r in rows] == [
        ("600399", "2018-12-28", 15),
        ("920001", "2025-05-21", 1),
    ]
    assert rows[0]["songzhuangu"] == pytest.approx(5.17)
    assert rows[0]["panhouliutong"] is None
    assert rows[1]["fenhong"] == 1
    rows[0]["peigu"] = 99
    assert rows[1]["peigu"] == 0


def test_specified_continuation_uses_actual_count_and_refills_window(client):
    """指定 205 只深市股票，按确认的组数续取、补满窗口，全程不加载码表。"""
    stocks = [(0, f"{i:06}") for i in range(1, 206)]
    sizes = iter([3, 200, 2])

    def respond(method, page, **kwargs):
        """输入一页代码，仅返回本轮确认的空事件组。"""
        return [(m, c, []) for m, c in page[: next(sizes)]]

    client.std_pool.call.side_effect = respond
    result = simple_api.get_stock_his_xdxr([c for _, c in stocks])
    assert result == []
    assert client.std_pool.host_scope.call_args_list == [call("szsh")] * 3
    assert [c.args[1] for c in client.std_pool.call.call_args_list] == [
        stocks[:200],
        stocks[3:203],
        stocks[203:],
    ]
    client.ensure_code_catalog.assert_not_called()


@pytest.mark.parametrize("failure", [None, [], TimeoutError("超时")])
def test_failed_page_does_not_return_partial_results(client, failure):
    """后续页无进展或连接池重试耗尽时，标明首个未确认代码并记录失败。"""
    client.std_pool.call.side_effect = [[(0, "000001", [])], failure]
    with pytest.raises(RuntimeError, match="600399"):
        zsdtdx.get_stock_his_xdxr(["000001", "600399"])
    assert client.std_pool.call.call_count == 2
    (entry,) = client._runtime_failures
    assert (entry["task"], entry["code"]) == ("stock_his_xdxr", "600399")
