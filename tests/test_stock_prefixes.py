"""离线验证股票统计、日线市场选择和跨站抽样的代码范围，不连接行情服务器。"""

from unittest.mock import Mock

import pytest

from tests.manual.compare_std_host_bars import FORCE_STOCKS, _pick_stocks
from tests.standard_daily import get_k_data
from zsdtdx.biz import stock_stat
from zsdtdx.engine.unified_client import UnifiedTdxClient
from zsdtdx.net.hq import TdxHq_API


@pytest.mark.parametrize("quotes_only", [True, False])
def test_stock_stat_keeps_sz_302(monkeypatch, quotes_only):
    """混合深市股票、指数和错市代码，两种模式都只返回深市 302，宽表还须请求财务。"""
    rows = [
        {"market": 0, "code": "302132", "price": 10, "last_close": 9, "vol": 100},
        {"market": 0, "code": "399001"},
        {"market": 1, "code": "302132"},
    ]
    client = Mock(config={})
    client.get_board_quote_rows_parallel.side_effect = lambda size, workers, keep: list(
        filter(keep, rows)
    )
    client.get_finance_info_batch_map.return_value = {"302132": {"total_shares": 123}}
    monkeypatch.setattr(
        stock_stat, "_load_stock_stat_static_maps", lambda client: ({}, {}, {}, {})
    )

    df = stock_stat._fetch_stock_stat_with_client(client, quotes_only=quotes_only)
    assert df["代码"].tolist() == ["302132"]
    if quotes_only:
        client.get_finance_info_batch_map.assert_not_called()
    else:
        assert client.get_finance_info_batch_map.call_args.args[0] == [(0, "302132")]
        assert df["总股本(万股)"].tolist() == [123]


@pytest.mark.parametrize(
    "market,prefix", [(0, "00"), (0, "30"), (1, "60"), (1, "68"), (2, "92")]
)
def test_stock_stat_and_catalog_accept_any_third_digit(market, prefix):
    """股票码表与行情按市场和前两位过滤，允许第三位扩展，不接受错市代码。"""
    client = UnifiedTdxClient.__new__(UnifiedTdxClient)
    for digit in range(10):
        code = f"{prefix}{digit}001"
        for source in (0, 1, 2):
            assert stock_stat.is_stock_stat_row(source, code) == (source == market)
            assert client._is_listed_std_stock(source, code) == (source == market)


@pytest.mark.parametrize(
    "market,code",
    [
        (0, "010001"),
        (0, "399001"),
        (0, "30212"),
        (0, "30AB12"),
        (1, "510300"),
        (2, "430001"),
        (2, "830001"),
        (2, "870001"),
        (2, "880001"),
        (3, "920001"),
    ],
)
def test_stock_stat_and_catalog_exclude_non_stock_codes(market, code):
    """排除非目标号段、已停用的北京旧号段、未知市场及非六位数字代码。"""
    client = UnifiedTdxClient.__new__(UnifiedTdxClient)
    assert not stock_stat.is_stock_stat_row(market, code)
    assert not client._is_listed_std_stock(market, code)


@pytest.mark.parametrize(
    "code, market", [("302132", 0), ("689009", 1), ("900901", 1), ("920001", 2)]
)
def test_get_k_data_market(code, market):
    """按六位代码检查日线请求市场，北交所与沪市 9 开头证券须分开。"""
    api = TdxHq_API()
    api.get_security_bars = Mock(return_value=[])
    get_k_data(api, code, "2026-01-01", "2026-01-31")
    assert api.get_security_bars.call_args.args[1:3] == (market, code)


def test_cross_host_sample_covers_all_sz_sh_prefixes():
    """前面各组样本充足时，默认百只样本仍覆盖 302、689 和全部强制对照股。"""
    api = Mock()
    prefixes = (
        ("000", "001", "002", "003", "300", "301", "302"),
        ("600", "601", "603", "605", "688", "689"),
    )
    api.get_security_list.side_effect = lambda market, start: [
        {"code": f"{prefix}{i:03d}", "name": "样本"}
        for prefix in prefixes[market]
        for i in range(20 if prefix not in {"302", "689"} else 1)
    ]
    picked = _pick_stocks(api)
    assert len(picked) == len(set(picked)) == 100
    assert set(FORCE_STOCKS).issubset(picked)
    assert {(0, "302000"), (1, "689000")}.issubset(picked)
    assert {(market, code[:2]) for market, code in picked} == {
        (0, "00"),
        (0, "30"),
        (1, "60"),
        (1, "68"),
    }
