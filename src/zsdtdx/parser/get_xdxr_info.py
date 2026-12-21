"""
模块：`parser/get_xdxr_info.py`。

职责：
1. 构造并解析标准行情除权除息记录请求。
2. 将协议二进制字段转换为上层可消费的数据结构。

边界：
1. 只负责单次请求组包与回包解析，不管理连接池、重试或 host 切换。
2. 网络错误由上层客户端处理；本模块只定义协议数据边界。
"""

# coding=utf-8

import struct
from collections import OrderedDict

import six

from zsdtdx.util.helper import get_datetime
from zsdtdx.parser.base import BaseParser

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


class GetXdXrInfo(BaseParser):
    def setParams(self, market, code):
        """
        输入：
        1. market: 输入参数，约束以协议定义与函数实现为准。
        2. code: 输入参数，约束以协议定义与函数实现为准。
        输出：
        1. 返回值语义由函数实现定义；无返回时为 `None`。
        用途：
        1. 执行 `setParams` 对应的协议处理、数据解析或调用适配逻辑。
        边界条件：
        1. 连接与重试由上层客户端负责；本函数只处理当前协议数据。
        """
        if type(code) is six.text_type:
            code = code.encode("utf-8")
        pkg = bytearray.fromhex("0c 1f 18 76 00 01 0b 00 0b 00 0f 00 01 00")
        pkg.extend(struct.pack("<B6s", market, code))
        self.send_pkg = pkg

    def parseResponse(self, body_buf):
        """解析除权回包，按原顺序返回事件列表，缺少完整头部时返回空列表。

        股本及增发数量以万股为单位，发行价为元/股，送转数按每十股计。
        保留协议单精度，事件不适用的字段填 None。
        """
        if len(body_buf) < 11:
            return []

        (num,) = struct.unpack_from("<H", body_buf, 9)
        pos = 11
        rows = []
        for _ in range(num):
            # 每条记录的市场、代码及保留位共占 8 字节。
            year, month, day, _, _, pos = get_datetime(9, body_buf, pos + 8)
            category, first, second, third, fourth = struct.unpack_from(
                "<B4f", body_buf, pos
            )
            pos += 17

            suogu = None
            panqianliutong = panhouliutong = qianzongguben = houzongguben = None
            issue_price = issue_shares_wan = None
            songzhuangu = fenhong = peigu = peigujia = None
            fenshu = xingquanjia = None
            if category == 1:
                fenhong, peigujia, songzhuangu, peigu = first, second, third, fourth
            elif category == 6:
                # 增发日记录发行价和本次发行数量，上市后的股本另见类别 8。
                issue_price, issue_shares_wan = second, third
            elif category in (11, 12):
                suogu = third
            elif category in (13, 14):
                xingquanjia, fenshu = first, third
            elif category == 15:
                # 每十股转增数。实际股本可能另有同日的类别 9 记录。
                songzhuangu = third
            elif category in (2, 3, 5, 7, 8, 9, 10):
                # 仅已确认的类别提供股本，类别 4 和未知类别保留事件信息。
                panqianliutong, qianzongguben = first, second
                panhouliutong, houzongguben = third, fourth

            row = OrderedDict(
                [
                    ("year", year),
                    ("month", month),
                    ("day", day),
                    ("category", category),
                    ("name", self.get_category_name(category)),
                    ("fenhong", fenhong),
                    ("peigujia", peigujia),
                    ("songzhuangu", songzhuangu),
                    ("peigu", peigu),
                    ("suogu", suogu),
                    ("panqianliutong", panqianliutong),
                    ("panhouliutong", panhouliutong),
                    ("qianzongguben", qianzongguben),
                    ("houzongguben", houzongguben),
                    ("fenshu", fenshu),
                    ("xingquanjia", xingquanjia),
                    ("issue_price", issue_price),
                    ("issue_shares_wan", issue_shares_wan),
                ]
            )
            rows.append(row)

        return rows

    def get_category_name(self, category_id):
        """
        输入：
        1. category_id: 输入参数，约束以协议定义与函数实现为准。
        输出：
        1. 返回值语义由函数实现定义；无返回时为 `None`。
        用途：
        1. 执行 `get_category_name` 对应的协议处理、数据解析或调用适配逻辑。
        边界条件：
        1. 连接与重试由上层客户端负责；本函数只处理当前协议数据。
        """
        if category_id in XDXR_CATEGORY_MAPPING:
            return XDXR_CATEGORY_MAPPING[category_id]
        else:
            return str(category_id)
