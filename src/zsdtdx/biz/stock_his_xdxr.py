"""
模块：`biz/stock_his_xdxr.py`。

职责：
1. 确定沪深北股票范围，校验用户指定的代码与市场。
2. 按请求顺序校验 0x000F 分组，返回带代码与日期的事件字典列表。

边界：
1. 码表加载、批量续取与网络重试由统一客户端负责。
2. 同日事件保留回包顺序，不填补股本、不合并事件、不按当前日期截断。
"""

from __future__ import annotations

from collections.abc import Sequence
from itertools import zip_longest
from typing import TYPE_CHECKING

from zsdtdx.params import TDXParams
from zsdtdx.util.helper import std_stock_market

if TYPE_CHECKING:
    from zsdtdx.engine.unified_client import UnifiedTdxClient


_MARKETS = {
    "sz": TDXParams.MARKET_SZ,
    "sh": TDXParams.MARKET_SH,
    "bj": TDXParams.MARKET_BJ,
}


def _normalize_stocks(codes: str | Sequence[str]) -> list[tuple[int, str]]:
    """输入指定股票代码，输出保序去重的市场及代码。空序列、非股票号段和错配前缀均报错。"""
    if isinstance(codes, str):
        codes = [codes]
    elif not isinstance(codes, Sequence) or isinstance(codes, (bytes, bytearray)):
        raise TypeError("codes 须为股票代码字符串或字符串序列")
    if not codes:
        raise ValueError("codes 不能为空序列，查询全市场请传 None")

    stocks = {}
    for raw in codes:
        if not isinstance(raw, str):
            raise TypeError(f"股票代码须为字符串，收到 {raw!r}")
        prefix, dot, code = raw.strip().lower().rpartition(".")
        code = code.strip()
        market = std_stock_market(code)
        if market is None or (dot and _MARKETS.get(prefix) != market):
            raise ValueError(f"无效的沪深北股票代码或市场前缀：{raw!r}")
        stocks[market, code] = None
    return list(stocks)


def fetch_stock_his_xdxr(
    client: UnifiedTdxClient, codes: str | Sequence[str] | None = None
) -> list[dict]:
    """取指定股票或全市场的历史事件，按股票和回包顺序返回扁平列表。

    指定代码跳过码表。空组不产生记录，缺组或错序则抛错。
    """
    stocks = (
        client.get_std_stock_targets() if codes is None else _normalize_stocks(codes)
    )
    if not stocks:
        raise RuntimeError("标准行情码表未返回沪深北股票")
    rows = []
    groups = client.get_stock_his_xdxr_groups(stocks)
    for target, group in zip_longest(stocks, groups):
        if group is None or target is None:
            raise RuntimeError("股票历史事件分组数与请求数不符")
        market, code, events = group
        if target != (market, code):
            raise RuntimeError(
                f"股票历史事件分组错位，期望 {target}，收到 {(market, code)}"
            )
        rows.extend(events)
    return rows
