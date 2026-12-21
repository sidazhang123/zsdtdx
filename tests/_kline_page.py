"""
模块：`tests/_kline_page.py`。

职责：把离线测试的原始行情行转换为列式分页输入。
边界：只适配字段与时间格式，成交量、成交额及行序不变，不执行行情请求。
"""

from datetime import datetime

import numpy as np

from zsdtdx.parser.kline_columns import KlineColumns


def page_from_rows(rows):
    """构造单个标准或扩展行情页，空输入对应合法空页。"""
    if not rows:
        return KlineColumns({})
    times = [datetime.fromisoformat(row["datetime"]) for row in rows]
    columns = {
        name: np.array([row[name] for row in rows])
        for name in rows[0]
        if name not in ("datetime", "_ts")
    }
    columns["_clock"] = np.array([int(t.strftime("%Y%m%d%H%M")) for t in times])
    columns["_ts"] = np.array(
        [int(row.get("_ts", t.timestamp())) for row, t in zip(rows, times)]
    )
    return KlineColumns(columns)
