"""gzip 单层直发：确定性压缩、发前计量、暂存/流式两种发送模式。

设计要点（与 README「gzip 单层直发」一节对应）：

* 压缩参数固定（level=9、wbits=31、mtime=0），同一份原层每次得到的 gzip 字节完全一致，
  因此可以在真正发送前算出**完整 gzip 正文长度**；
* 发前计量必须至少把仓库原文件完整读一遍（否则无法得到完整 gzip 长度）。
  若暂存上限放得下整份压缩正文，则保留它，发送时无需再读原文件（一遍读取 + 暂存）；
  否则只能在发送时重新压缩，需要第二遍读取（两遍读取 + 零暂存）；
* ``max_registry_read_bytes`` 限制一次尝试里从仓库原文件实际读出的字节数；
  ``max_staged_bytes`` 限制暂存的压缩正文字节数。固定大小的流式读写缓冲不计入暂存。
"""

from __future__ import annotations

import zlib
from dataclasses import dataclass
from typing import Literal

#: 压缩与发送共用的分块大小；与 store.CHUNK_SIZE 保持一致
GZIP_CHUNK_SIZE = 64
#: gzip 容器（zlib wbits=31 表示 gzip 头 + crc32 + isize）
GZIP_WBITS = 31
#: 固定压缩级别，保证同一输入得到相同 gzip 长度
GZIP_LEVEL = 9


class GzipInfeasible(Exception):
    """在读取/暂存/发送额度内无法完整发出这份 gzip 正文。

    携带已经发生的计量副作用（实读字节、暂存峰值、完整 gzip 长度），
    便于在无解响应里如实报告“读了多少、暂存多少”。
    """

    def __init__(
        self,
        reason: str,
        *,
        bytes_read: int = 0,
        staging_peak: int = 0,
        wire_size: int | None = None,
    ):
        super().__init__(reason)
        self.reason = reason
        self.bytes_read = bytes_read
        self.staging_peak = staging_peak
        self.wire_size = wire_size


@dataclass(frozen=True)
class GzipSizing:
    """一次发前计量的结果。"""

    wire_size: int = 0
    bytes_read: int = 0
    staging_peak: int = 0
    staged_body: bytes | None = None
    mode: Literal["staged", "streamed"] = "streamed"


def _new_compressor():
    return zlib.compressobj(GZIP_LEVEL, zlib.DEFLATED, GZIP_WBITS)


def gzip_bytes(payload: bytes) -> bytes:
    """一次性确定性压缩（供样例/测试估算 gzip 长度）。"""
    comp = _new_compressor()
    return comp.compress(payload) + comp.flush()


def gzip_size(payload: bytes) -> int:
    return len(gzip_bytes(payload))


def measure_and_stage(
    path: str,
    raw_size: int,
    read_limit: int | None,
    staging_limit: int | None,
) -> GzipSizing:
    """读取原层、确定性压缩，并在限额内决定「暂存发送」还是「流式重读发送」。

    规则：

    * 读完一遍是硬性下限：``read_limit < raw_size`` 直接判定无解；
    * 压缩正文不超过 ``staging_limit``（或未设置）时保留到内存，``mode=staged``；
    * 否则放弃保留，若 ``read_limit`` 够再读一遍（>= 2 * raw_size）则 ``mode=streamed``，
      否则判定无解；
    * ``staging_peak`` 为压缩正文在内存中的高水位（流式模式通常为 0；若曾短暂保留后
      因超限丢弃，则记录丢弃前的实际高水位，绝不超过 ``staging_limit``）。
    """
    if read_limit is not None and read_limit < raw_size:
        raise GzipInfeasible(
            f"仓库读取上限 {read_limit} 字节小于原层 {raw_size} 字节，连一遍都读不完，"
            "无法在发前算出完整 gzip 长度",
            bytes_read=0,
        )

    stage = bytearray()
    retain = True
    peak = 0
    wire_size = 0
    bytes_read = 0

    def emit(out: bytes) -> None:
        nonlocal retain, peak, wire_size, stage
        if not out:
            return
        wire_size += len(out)
        if not retain:
            return
        if staging_limit is not None and len(stage) + len(out) > staging_limit:
            # 放不下整份压缩正文：放弃暂存，改为发送时重读流式压缩
            retain = False
            return
        stage += out
        peak = max(peak, len(stage))

    comp = _new_compressor()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(GZIP_CHUNK_SIZE)
            if not chunk:
                break
            bytes_read += len(chunk)
            emit(comp.compress(chunk))
    emit(comp.flush())

    if bytes_read != raw_size:
        raise GzipInfeasible(
            f"仓库原文件实际读出 {bytes_read} 字节，与声明 {raw_size} 字节不一致，拒绝发送",
            bytes_read=bytes_read,
            staging_peak=peak,
            wire_size=wire_size,
        )

    if retain:
        # 整份压缩正文已在暂存中：只需这一遍读取
        return GzipSizing(
            wire_size=wire_size,
            bytes_read=bytes_read,
            staging_peak=peak,
            staged_body=bytes(stage),
            mode="staged",
        )

    needed = bytes_read + raw_size
    if read_limit is not None and read_limit < needed:
        raise GzipInfeasible(
            f"暂存上限 {staging_limit} 字节放不下 {wire_size} 字节压缩正文，发送时需重读原层"
            f"（共需读 {needed} 字节），但仓库读取上限仅 {read_limit} 字节",
            bytes_read=bytes_read,
            staging_peak=peak,
            wire_size=wire_size,
        )
    return GzipSizing(
        wire_size=wire_size,
        bytes_read=bytes_read,
        staging_peak=peak,
        staged_body=None,
        mode="streamed",
    )


def iter_compressed(path: str):
    """按分块重新压缩原文件，产出 (gzip 片段, 本段读取的原文件字节数)。"""
    comp = _new_compressor()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(GZIP_CHUNK_SIZE)
            if not chunk:
                break
            yield comp.compress(chunk), len(chunk)
        yield comp.flush(), 0
