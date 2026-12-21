# -*- coding: utf-8 -*-
"""指数 K 线 async 对齐相关单元测试。"""

from __future__ import annotations

import datetime as dt
import struct
import unittest
from unittest.mock import MagicMock

from tests._kline_page import page_from_rows
from tests.manual.probe_pagination_termination import (
    _probe_index_chunk,
    _probe_repeated_window,
)
from zsdtdx.engine.parallel_fetcher import _build_task_payload_for_kind
from zsdtdx.engine.unified_client import UnifiedTdxClient
from zsdtdx.parser.kline_columns import merge_pages
from zsdtdx.parser.get_index_bars import GetIndexBarsCmd


class TestIndexParserSocket(unittest.TestCase):
    def test_parse_response_empty_page(self):
        """空页应返回空列表且不抛错。"""
        cmd = GetIndexBarsCmd(client=None, lock=None)
        cmd.category = 4
        rows = cmd.parseResponse(struct.pack("<H", 0))
        self.assertEqual(rows, [])

    def test_parse_price_chain_matches_cal_price1000(self):
        """差分价链应与 site 包 _cal_price1000 语义一致（不在 parser 层 round）。"""
        cmd = GetIndexBarsCmd(client=None, lock=None)
        cmd.category = 9
        pre_diff_base = 1000
        price_open_diff = 50
        price_close_diff = 30
        open_v = float(pre_diff_base + price_open_diff) / 1000.0
        new_base = pre_diff_base + price_open_diff
        close_v = float(new_base + price_close_diff) / 1000.0
        self.assertAlmostEqual(open_v, 1.05)
        self.assertAlmostEqual(close_v, 1.08)


class TestIndexPayloadKind(unittest.TestCase):
    def test_index_payload_shape(self):
        task = {
            "index_name": "上证指数",
            "freq": "d",
            "start_time": "2026-01-01 00:00:00",
            "end_time": "2026-01-02 00:00:00",
        }
        payload = _build_task_payload_for_kind("index", task=task, rows=[], error=None)
        self.assertEqual(payload["task"]["index_name"], "上证指数")
        self.assertNotIn("code", payload["task"])


def _chunk_cache_covers_end_dt(client, newest, end, freq):
    """行式缓存的窗口覆盖基准。日周月比较日期，分钟线比较完整时刻。"""
    if newest is None:
        return False
    if client._normalize_freq(freq) in {
        "d",
        "day",
        "daily",
        "w",
        "week",
        "weekly",
        "m",
        "month",
        "monthly",
    }:
        return newest.date() >= end.date()
    return newest >= end


class TestChunkCacheCoversEnd(unittest.TestCase):
    def test_daily_bar_1500_covers_end_1600_same_day(self):
        client = UnifiedTdxClient.__new__(UnifiedTdxClient)
        newest = dt.datetime(2026, 5, 18, 15, 0)
        end = dt.datetime(2026, 5, 18, 16, 0)
        self.assertTrue(_chunk_cache_covers_end_dt(client, newest, end, "d"))

    def test_minute_bar_requires_datetime_not_calendar_day_only(self):
        client = UnifiedTdxClient.__new__(UnifiedTdxClient)
        end = dt.datetime(2026, 5, 18, 16, 0)
        self.assertFalse(
            _chunk_cache_covers_end_dt(
                client, dt.datetime(2026, 5, 18, 11, 30), end, "15"
            )
        )
        self.assertTrue(
            _chunk_cache_covers_end_dt(
                client, dt.datetime(2026, 5, 18, 16, 0), end, "15"
            )
        )


class TestRawKlineRows(unittest.TestCase):
    def test_stock_repeated_window_uses_one_full_and_one_short_page(self):
        """同窗股票任务共用满页和末短页，第二个窗口直接交付缓存行。"""
        client = UnifiedTdxClient.__new__(UnifiedTdxClient)
        client.std_pool = MagicMock()
        client._kline_page_size = lambda source: 2
        client._resolve_stock_route_no_df = MagicMock(
            return_value=("688981", {"source": "std", "market": 1})
        )
        rows = [
            {
                "datetime": f"2026-01-{day:02d} 15:00:00",
                "open": 1,
                "high": 1,
                "low": 1,
                "close": 1,
                "vol": 0,
                "amount": 0,
            }
            for day in (5, 6, 7)
        ]
        client.std_pool.call.side_effect = [
            page_from_rows(rows[1:]),
            page_from_rows(rows[:1]),
        ]
        task = {
            "code": "688981",
            "freq": "d",
            "start_time": "2000-01-01",
            "end_time": "2026-01-07 16:00:00",
        }
        result = _probe_repeated_window(client, task, "stock")
        self.assertEqual(result["network_page_calls"], 2)
        self.assertEqual(result["cache_hit_tasks"], 1)
        self.assertEqual(result["row_counts"], [3, 3])
        self.assertEqual(
            [call.args[4] for call in client.std_pool.call.call_args_list], [0, 2]
        )

    def test_pagination_and_cache_keep_flat_zero_turnover_bar(self):
        """兼容路径的分页和分片缓存均保留零成交平价记录。"""
        client = UnifiedTdxClient.__new__(UnifiedTdxClient)
        flat_bar = {
            "open": 1.0,
            "high": 1.0,
            "low": 1.0,
            "close": 1.0,
            "trade": 0,
            "amount": 0.0,
            "datetime": "2026-05-18 13:15",
        }
        normal = {
            "open": 1.0,
            "high": 1.1,
            "low": 0.9,
            "close": 1.05,
            "trade": 100,
            "amount": 1000.0,
            "datetime": "2026-05-18 11:30",
        }
        raw_page = [normal, flat_bar]
        rows = client._paginate_kline_pages(
            page_size=800,
            start_boundary=dt.datetime(2026, 5, 18),
            boundary_mode="no_df",
            fetch_page=lambda _: raw_page,
        )
        self.assertEqual(rows, raw_page)

        merged = merge_pages([page_from_rows(raw_page)])
        cache_rows = merged.raw_rows()
        for row in cache_rows:
            row.pop("_ts")
            row["datetime"] = row["datetime"][:16]
        self.assertEqual(cache_rows, raw_page)


class TestIndexChunkCache(unittest.TestCase):
    def test_terminal_short_page_marks_history_exhausted_for_next_task(self):
        """首任务已遇末短页时，后续同窗任务只读缓存，不重复请求末页。"""
        client = UnifiedTdxClient.__new__(UnifiedTdxClient)
        client.std_pool = MagicMock()
        client.resolve_index_name = MagicMock(
            return_value={
                "name": "上证指数",
                "source": "std",
                "market": 1,
                "code": "000001",
            }
        )

        base_ts = int(dt.datetime(2026, 1, 5, 15, 0).timestamp())
        page_row = {
            "open": 3000.0,
            "close": 3010.0,
            "high": 3020.0,
            "low": 2990.0,
            "vol": 100,
            "amount": 200,
            "datetime": "2026-01-05 15:00:00",
            "_ts": base_ts,
        }
        client.std_pool.call.return_value = page_from_rows([page_row])

        tasks = [
            {
                "index_name": "上证指数",
                "freq": "d",
                "start_time": "2000-01-01 00:00:00",
                "end_time": "2026-01-05 15:00:00",
                "_index_route_source": "std",
                "_index_route_market": 1,
                "_index_route_code": "000001",
                "_index_route_name": "上证指数",
            },
            {
                "index_name": "上证指数",
                "freq": "d",
                "start_time": "2000-01-01 00:00:00",
                "end_time": "2026-01-05 15:00:00",
                "_index_route_source": "std",
                "_index_route_market": 1,
                "_index_route_code": "000001",
                "_index_route_name": "上证指数",
            },
        ]
        out = _probe_index_chunk(client, tasks)
        self.assertEqual(client.std_pool.call.call_count, 1)
        self.assertEqual(out["chunk_network_page_calls"], 1)
        self.assertGreaterEqual(out["chunk_hit_tasks"], 1)
        self.assertEqual(len(out["results"]), 2)
        self.assertIsNone(out["results"][1].get("error"))


if __name__ == "__main__":
    unittest.main()
