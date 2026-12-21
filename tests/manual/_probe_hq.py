"""
模块：手工行情探测共用的协议扩展。

职责：提供原始报文、五档快照、证券总数和合约总数查询。
边界：只在脚本创建的连接上启用，沿用生产解析基类和连接池的重试规则。
"""

import struct
from contextlib import closing, contextmanager

from zsdtdx import get_client
from zsdtdx.net.base_socket_client import update_last_ack_time
from zsdtdx.net.exhq import TdxExHq_API
from zsdtdx.net.hq import TdxHq_API
from zsdtdx.parser.base import BaseParser
from zsdtdx.parser.get_security_quotes import GetSecurityQuotesCmd


class RawParser(BaseParser):
    """传递脚本已组好的请求包，回包校验和解压仍由 BaseParser 处理。"""

    def setParams(self, pkg):
        """使用完整的请求字节，不再附加协议头。"""
        self.send_pkg = pkg

    def parseResponse(self, body_buf):
        """返回解压后的正文，字段由各探测脚本解析。"""
        return body_buf


class GetSecurityCountCmd(BaseParser):
    """查询单个标准行情市场的证券数量。"""

    def setParams(self, market):
        """用 16 位市场号构造 0x044E 请求。"""
        self.send_pkg = bytearray.fromhex("0c 0c 18 6c 00 01 08 00 08 00 4e 04")
        self.send_pkg.extend(struct.pack("<H", market))
        self.send_pkg.extend(b"\x75\xc7\x33\x01")

    def parseResponse(self, body_buf):
        """返回正文开头的证券数量，短包由 struct 报错。"""
        return struct.unpack_from("<H", body_buf)[0]


class GetInstrumentCount(BaseParser):
    """查询扩展行情服务器声明的总条数，供分页探测对照。"""

    def setup(self):
        """生成无参数的 0x23F0 请求。"""
        self.send_pkg = bytearray.fromhex("01 03 48 66 00 01 02 00 02 00 f0 23")

    def parseResponse(self, body_buf):
        """读取偏移 19 处的总条数，短包由 struct 报错。"""
        return struct.unpack_from("<I", body_buf, 19)[0]


class ProbeHqAPI(TdxHq_API):
    """为标准行情探测提供直连和连接池按方法名调用的接口。"""

    def send_raw_pkg(self, pkg):
        """发送完整请求，返回解压后正文，协议异常直接抛出。"""
        cmd = RawParser(self.client, lock=self.lock)
        cmd.setParams(pkg)
        return cmd.call_api()

    @update_last_ack_time
    def get_security_quotes(
        self, all_stock, code=None, *, security_type=None, decimal_point=None
    ):
        """查询单个市场代码对或一批证券的五档报价，精度交给报价解析器。"""
        if code is not None:
            all_stock = [(all_stock, code)]
        elif (
            isinstance(all_stock, (list, tuple))
            and len(all_stock) == 2
            and type(all_stock[0]) is int
        ):
            all_stock = [all_stock]
        cmd = GetSecurityQuotesCmd(self.client, lock=self.lock)
        cmd.setParams(
            all_stock, security_type=security_type, decimal_point=decimal_point
        )
        return cmd.call_api()

    @update_last_ack_time
    def get_security_count(self, market):
        """按市场返回证券数，供码表下载前后核对。"""
        cmd = GetSecurityCountCmd(self.client, lock=self.lock)
        cmd.setParams(market)
        return cmd.call_api()


class ProbeExHqAPI(TdxExHq_API):
    """为扩展行情分页探测提供总条数查询。"""

    @update_last_ack_time
    def get_instrument_count(self):
        """返回服务器声明的合约数，不参与分页终止判断。"""
        return GetInstrumentCount(self.client).call_api()


@contextmanager
def get_probe_client():
    """为探测创建独立连接池，退出时关闭，不修改外层行情上下文。"""
    # UnifiedTdxClient.__enter__ 会另建连接池，因此直接管理本实例的生命周期。
    with closing(get_client(separate_instance=True)) as client:
        client.std_pool.api_cls = ProbeHqAPI
        if client.preconnect_on_enter:
            client._warmup_connections()
        yield client
