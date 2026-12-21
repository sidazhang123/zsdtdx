"""港股 K 线负成交额归零回归。"""

import datetime as dt
from unittest.mock import MagicMock

import pandas as pd

from tests._kline_page import page_from_rows
from zsdtdx.engine.columnar_kline import fetch_chunk_columns, materialize_task_columns
from zsdtdx.engine.unified_client import UnifiedTdxClient


def _normalizer_client() -> UnifiedTdxClient:
    client = UnifiedTdxClient.__new__(UnifiedTdxClient)
    client._normalize_freq = lambda freq: str(freq)
    client._stock_code_with_prefix_no_df = lambda source, market, code: str(code)
    client._stock_code_with_prefix = lambda **kwargs: str(kwargs["code"])
    return client


def test_hk_task_rows_clamp_negative_amount_without_changing_volume():
    """港股 task 路径仅归零负成交额，成交量保持服务端原值。"""
    client = _normalizer_client()
    bar_time = dt.datetime(2026, 9, 15, 10, 30)
    rows = [
        {
            "open": 5.32,
            "high": 5.39,
            "low": 5.32,
            "close": 5.34,
            "trade": 40,
            "amount": -5138,
            "datetime": "2026-09-15 10:30:00",
            "_ts": int(bar_time.timestamp()),
        }
    ]

    client.ex_pool = MagicMock()
    client.ex_pool.call.return_value = page_from_rows(rows)
    client._resolve_stock_route_no_df = MagicMock(
        return_value=("00045", {"source": "ex", "market": 31})
    )
    task = {
        "code": "00045",
        "freq": "15",
        "start_time": dt.datetime(2026, 9, 14),
        "end_time": dt.datetime(2026, 9, 18, 23, 59, 59),
    }
    chunk = fetch_chunk_columns(client, [task], kind="stock")
    result = materialize_task_columns(client, chunk["results"][0])

    assert result[0]["amount"] == 0
    assert result[0]["volume"] == 40


def test_hk_dataframe_path_clamps_negative_amount_without_changing_volume():
    """港股 DataFrame 兼容路径与 task 路径保持相同契约。"""
    client = _normalizer_client()
    frame = pd.DataFrame(
        [
            {
                "open": 0.31,
                "high": 0.31,
                "low": 0.31,
                "close": 0.31,
                "trade": 25,
                "amount": -63718,
                "datetime": "2026-09-17 10:15:00",
            }
        ]
    )

    result = client._normalize_stock_kline_fields(
        df=frame,
        source="ex",
        market=31,
        code="00410",
        freq="15",
    )

    assert result.iloc[0]["amount"] == 0
    assert result.iloc[0]["volume"] == 25


def test_standard_stock_amount_is_not_clamped():
    """负值归零只作用于扩展行情股票，不改变标准行情语义。"""
    client = _normalizer_client()
    frame = pd.DataFrame(
        [
            {
                "open": 10,
                "high": 10,
                "low": 10,
                "close": 10,
                "vol": 5,
                "amount": -1,
                "datetime": "2026-09-17 10:15:00",
            }
        ]
    )

    result = client._normalize_stock_kline_fields(
        df=frame,
        source="std",
        market=1,
        code="600000",
        freq="15",
    )

    assert result.iloc[0]["amount"] == -1
    assert result.iloc[0]["volume"] == 5


def test_hk_dataframe_keeps_flat_zero_turnover_bar():
    """港股原始 DataFrame 和字段规范化均保留零成交平价记录。"""
    client = _normalizer_client()
    rows = [
        {
            "open": 0.31,
            "high": 0.31,
            "low": 0.31,
            "close": 0.31,
            "trade": 0,
            "amount": 0,
            "datetime": "2026-09-17 10:15:00",
        }
    ]
    frame = client._kline_dataframe(
        rows,
        "00410",
        71,
        "港股通",
        "ex",
        "15",
        pd.Timestamp("2026-09-17 09:30"),
        pd.Timestamp("2026-09-17 16:00"),
    )
    result = client._normalize_stock_kline_fields(frame, "ex", 71, "00410", "15")

    assert len(result) == 1
    assert result.iloc[0]["volume"] == result.iloc[0]["amount"] == 0
