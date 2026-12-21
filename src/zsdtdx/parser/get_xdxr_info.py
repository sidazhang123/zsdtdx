"""
模块：`parser/get_xdxr_info.py`。

职责：
1. 组装标准行情 0x000F 批量请求，按证券分组解码除权除息及股本事件。
2. 核对响应与请求的前缀，保留证券和事件的原始顺序。

边界：
1. 一次响应可能只覆盖请求前缀，未声明的尾组不计入结果，续取由上层处理。
2. 不管理连接、重试或主机切换，不补齐股本或合并同日事件。
"""

import struct
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from numbers import Integral
from sys import intern

from zsdtdx.parser.base import BaseParser, ResponseRecvFails

MAX_XDXR_BATCH = 200
_GROUP = struct.Struct("<7sH")  # 市场及代码、事件条数
_EVENT = struct.Struct("<7sxIB4f")  # 市场及代码、保留位、日期、类别、四个数值

XDXR_CATEGORY_MAPPING = {
    1: "除权除息",
    2: "送配股上市",
    3: "非流通股上市",
    4: "未知股本变动",
    5: "股本变化",
    6: "增发新股",
    7: "股份回购",
    8: "增发新股上市",
    9: "转配股上市",
    10: "可转债上市",
    11: "扩缩股",
    12: "非流通股缩股",
    13: "送认购权证",
    14: "送认沽权证",
    15: "转增股本",
}


@dataclass
class _XdxrEvent:
    """按固定字段构造事件。交付实例字典，使 CPython 可共享各行的键表。"""

    code: str
    date: str
    category: int
    name: str
    fenhong: float | None = None
    songzhuangu: float | None = None
    peigu: float | None = None
    peigujia: float | None = None
    qianzongguben: float | None = None
    houzongguben: float | None = None
    panqianliutong: float | None = None
    panhouliutong: float | None = None
    issue_price: float | None = None
    issue_shares_wan: float | None = None
    suogu: float | None = None
    xingquanjia: float | None = None
    fenshu: float | None = None


def _read_group(body: memoryview, pos: int) -> tuple[bytes, memoryview, int]:
    """从正文偏移处取出证券标识、事件区和下一组偏移，组头或事件不完整时抛错。"""
    if pos + _GROUP.size > len(body):
        raise ResponseRecvFails("0x000F 除权回包的证券组头不完整")
    key, count = _GROUP.unpack_from(body, pos)
    if key[0] not in (0, 1, 2) or not key[1:].isdigit():
        raise ResponseRecvFails(f"0x000F 除权回包证券标识异常 {key!r}")
    pos += _GROUP.size
    end = pos + count * _EVENT.size
    if end > len(body):
        raise ResponseRecvFails(
            f"0x000F 除权回包事件不完整，证券 {key!r} 应有 {count} 条"
        )
    return key, body[pos:end], end


class GetXdXrInfoBatch(BaseParser):
    """标准行情 0x000F 单次批量查询，返回服务端声明已处理的证券分组。"""

    _requested: list[bytes] | None = None

    def setParams(self, stocks: Sequence[tuple[int, str]]) -> None:
        """按输入顺序构造请求，接受 1 至 200 个标准市场号与六位代码。"""
        if not 1 <= len(stocks) <= MAX_XDXR_BATCH:
            raise ValueError(f"0x000F 批量条数须为 1..{MAX_XDXR_BATCH}")
        requested = []
        for market, code in stocks:
            if (
                isinstance(market, bool)
                or not isinstance(market, Integral)
                or market not in (0, 1, 2)
            ):
                raise ValueError(f"0x000F 非法市场号 {market!r}")
            if (
                not isinstance(code, str)
                or len(code) != 6
                or not code.isascii()
                or not code.isdigit()
            ):
                raise ValueError(f"0x000F 非法证券代码 {code!r}")
            requested.append(struct.pack("<B6s", market, code.encode("ascii")))
        length = 4 + 7 * len(requested)
        self.send_pkg = struct.pack(
            "<6xHHHH", length, length, 0x000F, len(requested)
        ) + b"".join(requested)
        self._requested = requested

    def parseResponse(self, body_buf: bytes) -> list[tuple[int, str, list[dict]]]:
        """解析已解压正文，保留零事件组，拒绝无进展、错位及截断的回包。"""
        if not body_buf or len(body_buf) < 2:
            raise ResponseRecvFails("0x000F 除权回包缺少证券组数")
        body = memoryview(body_buf)
        (count,) = struct.unpack_from("<H", body)
        limit = len(self._requested) if self._requested is not None else MAX_XDXR_BATCH
        if not 1 <= count <= limit:
            raise ResponseRecvFails(f"0x000F 除权回包组数异常 {count}，预期 1..{limit}")
        groups = []
        pos = 2
        for index in range(count):
            key, events, pos = _read_group(body, pos)
            if self._requested is not None and key != self._requested[index]:
                raise ResponseRecvFails(
                    f"0x000F 第 {index + 1} 组证券不匹配，预期 {self._requested[index]!r}，收到 {key!r}"
                )
            code = key[1:].decode("ascii")
            groups.append((key[0], code, self._parse_events(key, code, events)))

        # 抓包中短回包常附带下一批首组。只核对其边界及标识，不把它计入本次进度。
        if pos < len(body):
            key, events, pos = _read_group(body, pos)
            if (
                count == limit
                or pos != len(body)
                or (self._requested is not None and key != self._requested[count])
                or any(row[0] != key for row in _EVENT.iter_unpack(events))
            ):
                raise ResponseRecvFails("0x000F 除权回包包含异常尾组")
        return groups

    @staticmethod
    def _parse_events(key: bytes, code: str, events: memoryview) -> list[dict]:
        """解析单组证券的定长事件，按原顺序返回，事件标识不符时拒绝整包。

        股本及增发数量以万股为单位，发行价为元/股，送转数按每十股计。
        保留协议单精度，事件不适用的字段填 None。
        """
        rows = []
        for (
            identity,
            ymd,
            category,
            first,
            second,
            third,
            fourth,
        ) in _EVENT.iter_unpack(events):
            if identity != key:
                raise ResponseRecvFails(
                    f"0x000F 事件证券 {identity!r} 与组头 {key!r} 不匹配"
                )
            year, md = divmod(ymd, 10000)
            month, day = divmod(md, 100)
            try:
                event_date = intern(date(year, month, day).isoformat())
            except ValueError as exc:
                raise ResponseRecvFails(
                    f"0x000F 证券 {key!r} 的事件日期非法 {ymd}"
                ) from exc

            name = XDXR_CATEGORY_MAPPING.get(category) or str(category)
            row = _XdxrEvent(code, event_date, category, name)
            if category == 1:
                row.fenhong, row.peigujia = first, second
                row.songzhuangu, row.peigu = third, fourth
            elif category == 6:
                # 增发日记录发行价和本次发行数量，上市后的股本另见类别 8。
                row.issue_price, row.issue_shares_wan = second, third
            elif category in (11, 12):
                row.suogu = third
            elif category in (13, 14):
                row.xingquanjia, row.fenshu = first, third
            elif category == 15:
                # 每十股转增数。实际股本可能另有同日的类别 9 记录。
                row.songzhuangu = third
            elif category in (2, 3, 5, 7, 8, 9, 10):
                row.panqianliutong, row.qianzongguben = first, second
                row.panhouliutong, row.houzongguben = third, fourth
            rows.append(vars(row))
        return rows
