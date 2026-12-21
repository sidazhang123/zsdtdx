"""标准行情日线的离线分页用例，共用真实市场判定和协议周期。"""

import pandas as pd

from zsdtdx.engine.unified_client import UnifiedTdxClient
from zsdtdx.params import TDXParams
from zsdtdx.util.helper import std_stock_market


def get_k_data(api, code, start_date, end_date):
    """按代码取最多十页日线，短页即停，按日期升序截取闭区间。"""
    code = str(code)
    market = std_stock_market(code)
    if market is None:
        sh = code.startswith(("5", "6", "9", "126", "110", "201", "202", "203", "204"))
        market = TDXParams.MARKET_SH if sh else TDXParams.MARKET_SZ

    page_size = TDXParams.MAX_KLINE_COUNT
    pages = []
    for start in range(0, 10 * page_size, page_size):
        page = api.get_security_bars(
            UnifiedTdxClient.PERIOD_MAP["d"], market, code, start, page_size
        )
        if not page:
            break
        pages.append(page)
        if len(page) < page_size:
            break
    if not pages:
        return pd.DataFrame()
    frame = pd.DataFrame.from_records(row for page in reversed(pages) for row in page)
    frame["date"] = frame.pop("datetime").astype(str).str[:10]
    frame["code"] = code
    return frame.set_index("date", drop=False).loc[start_date:end_date]
