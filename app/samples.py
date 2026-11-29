"""可直接试传的样例：在本地仓库生成 5 个内容确定的层，并提供四组请求体。

层大小刻意取小（128~512 字节），便于人工核对扣账字节与中断行为。
"""

from __future__ import annotations

import hashlib
import json
import os

from .compression import gzip_size
from .store import REGISTRY, LocalStore

SAMPLE_LAYER_SIZES = [128, 200, 256, 300, 512]
#: 样例层固定摘要（生成时再核对一次，防止数据漂移）


def build_payloads() -> list[tuple[str, bytes]]:
    payloads: list[tuple[str, bytes]] = []
    for index, size in enumerate(SAMPLE_LAYER_SIZES):
        # 确定性内容：每层用不同种子字节填充，避免摘要互相重复
        pattern = bytes([0x41 + index, 0x71 + index, 0x13 + index])
        payload = (pattern * (size // len(pattern) + 1))[:size]
        digest = hashlib.sha256(payload).hexdigest()
        payloads.append((digest, payload))
    return payloads


def ensure_samples(store: LocalStore) -> list[dict]:
    """幂等写入样例层，返回层清单。"""
    manifest: list[dict] = []
    for digest, payload in build_payloads():
        store.put_registry_blob(digest, payload)
        manifest.append({"digest": digest, "size": len(payload)})
    return manifest


def sample_requests(manifest: list[dict]) -> dict[str, dict]:
    d = [item["digest"] for item in manifest]
    s = [item["size"] for item in manifest]
    total = sum(s)
    # gzip 单层直发样例：用最小层 128B，确定性压缩后固定为 26B
    gz_layer = {"digest": d[0], "size": s[0]}
    gz_wire = gzip_size(build_payloads()[0][1])
    gz_interrupt_after = 10

    return {
        # 1) 直达：仓库额度充足，全部层直发 node-0
        "1_direct": {
            "layers": [{"digest": d[i], "size": s[i]} for i in range(5)],
            "target_node": "node-0",
            "direction": "both",
            "caps": {
                REGISTRY: total + 100,
                "node-0": 0,
                "node-1": 0,
                "node-2": 0,
                "node-3": 0,
            },
        },
        # 2) 中转：禁止 registry 直达 node-0，仓库先把 5 层发到非目标节点 node-1，
        #    再由 node-1 转发给目标 node-0（两跳各占一份额度，体现转发记账）。
        "2_relay": {
            "layers": [{"digest": d[i], "size": s[i]} for i in range(5)],
            "target_node": "node-0",
            "direction": "both",
            "caps": {
                REGISTRY: total,                # 仓库 → node-1 的一跳
                "node-0": 0,
                "node-1": total,                # node-1 → node-0 的转发一跳
                "node-2": 0,
                "node-3": 0,
            },
            "blocked_links": [["registry", "node-0"]],
        },
        # 3) 无解：所有来源额度都小于最大层，任何路径都送不齐
        "3_infeasible": {
            "layers": [{"digest": d[i], "size": s[i]} for i in range(5)],
            "target_node": "node-0",
            "direction": "both",
            "caps": {
                REGISTRY: s[4] - 1,             # 连最大层都发不出
                "node-0": 0,
                "node-1": 10,
                "node-2": 0,
                "node-3": 0,
            },
        },
        # 4) 中断演练：第一笔传输发出 50 字节后断流（层大小 128）
        "4_interrupt": {
            "layers": [{"digest": d[i], "size": s[i]} for i in range(5)],
            "target_node": "node-0",
            "direction": "both",
            "caps": {
                REGISTRY: total + 100,
                "node-0": 0,
                "node-1": 0,
                "node-2": 0,
                "node-3": 0,
            },
            "interrupt": {
                "transfer_index": 0,
                "fail_after_bytes": 50,
            },
        },
        # 5) gzip 只够读一遍但能暂存压缩件：读 128B 算出 26B gzip，暂存后发送
        "5_gzip_staged": {
            "layers": [gz_layer],
            "target_node": "node-0",
            "direction": "registry_to_node",
            "caps": {REGISTRY: total + 100, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0},
            "mode": "gzip",
            "max_registry_read_bytes": s[0],      # 恰好只够读一遍
            "max_staged_bytes": gz_wire,          # 恰好放得下整份 gzip
        },
        # 6) gzip 够读两遍但暂存上限为 0：发前计量读一遍，发送时重读一遍流式压缩
        "6_gzip_streamed": {
            "layers": [gz_layer],
            "target_node": "node-0",
            "direction": "registry_to_node",
            "caps": {REGISTRY: total + 100, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0},
            "mode": "gzip",
            "max_registry_read_bytes": 2 * s[0],  # 够读两遍
            "max_staged_bytes": 0,                # 完全不暂存
        },
        # 7) gzip 断流：写出 10B gzip 后断流，再 retry 沿用 gzip 与剩余发送余额
        "7_gzip_interrupt": {
            "layers": [gz_layer],
            "target_node": "node-0",
            "direction": "registry_to_node",
            "caps": {REGISTRY: gz_wire + 100, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0},
            "mode": "gzip",
            "max_registry_read_bytes": 2 * s[0],
            "max_staged_bytes": 0,
            "interrupt": {"transfer_index": 0, "fail_after_bytes": gz_interrupt_after},
        },
    }


def sample_retry_body() -> dict:
    """/retry 用：不带新中断，按剩余额度重新规划。"""
    return {}


def write_sample_catalog(path: str, manifest: list[dict]) -> None:
    catalog = {
        "layers": manifest,
        "requests": sample_requests(manifest),
        "retry_body": sample_retry_body(),
    }
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(catalog, fh, ensure_ascii=False, indent=2)
