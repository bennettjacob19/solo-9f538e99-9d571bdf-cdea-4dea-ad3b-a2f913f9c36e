"""gzip 单层仓库直发：两种额度组合、发前计量、断流重试与接收端校验。"""

from __future__ import annotations

import os
import zlib

import pytest
from fastapi.testclient import TestClient

from app.compression import gzip_size


@pytest.fixture()
def client(monkeypatch):
    import tempfile

    tmpdir = tempfile.mkdtemp(prefix="preheat-gzip-")
    monkeypatch.setenv("PREHEAT_DATA_DIR", tmpdir)
    monkeypatch.setenv("PREHEAT_NODE_COUNT", "4")

    from app.main import app

    with TestClient(app) as c:
        yield c, tmpdir


def _layer(client, index=0):
    layers = client.get("/api/v1/samples").json()["layers"]
    return layers[index]


def _payload(client, data_dir, layer):
    with open(os.path.join(data_dir, "registry", "blobs", layer["digest"]), "rb") as fh:
        return fh.read()


def _gzip_request(layer, **overrides):
    req = {
        "layers": [layer],
        "target_node": "node-0",
        "direction": "registry_to_node",
        "caps": {"registry": 1000},
        "mode": "gzip",
    }
    req.update(overrides)
    return req


def _node0_files(data_dir):
    return sorted(os.listdir(os.path.join(data_dir, "nodes/node-0/blobs")))


def test_gzip_staged_single_pass_with_enough_staging(client):
    """只够读一遍但能暂存压缩件：发前计量读一遍即保留整份 gzip 并直接发送。"""
    c, data_dir = client
    layer = _layer(c)
    wire = gzip_size(_payload(c, data_dir, layer))
    req = _gzip_request(
        layer, max_registry_read_bytes=layer["size"], max_staged_bytes=wire
    )
    body = c.post("/api/v1/rounds", json=req).json()

    assert body["status"] == "completed", body["note"]
    assert body["feasible"] is True
    # 只读一遍：读取上限恰好等于原层字节数
    assert body["gzip_attempts"][-1]["mode"] == "staged"
    assert body["gzip_attempts"][-1]["registry_read_bytes"] == layer["size"]
    assert body["gzip_attempts"][-1]["staging_peak_bytes"] == wire
    # 按 gzip 实发字节扣账，而非原层字节
    assert body["sources"]["registry"]["sent"] == wire
    assert body["attempts"][0]["registry_read_bytes"] == layer["size"]
    assert body["attempts"][0]["staging_peak_bytes"] == wire
    # 接收端还原后发布的就是原层
    assert _node0_files(data_dir) == [layer["digest"]]
    published = os.path.join(data_dir, "nodes/node-0/blobs", layer["digest"])
    assert os.path.getsize(published) == layer["size"]


def test_gzip_streamed_two_passes_with_zero_staging(client):
    """够读两遍但暂存上限为 0：发前计量读一遍算长度，发送时重读流式压缩。"""
    c, data_dir = client
    layer = _layer(c)
    wire = gzip_size(_payload(c, data_dir, layer))
    req = _gzip_request(
        layer, max_registry_read_bytes=2 * layer["size"], max_staged_bytes=0
    )
    body = c.post("/api/v1/rounds", json=req).json()

    assert body["status"] == "completed", body["note"]
    assert body["gzip_attempts"][-1]["mode"] == "streamed"
    assert body["gzip_attempts"][-1]["registry_read_bytes"] == 2 * layer["size"]
    assert body["gzip_attempts"][-1]["staging_peak_bytes"] == 0
    assert body["sources"]["registry"]["sent"] == wire
    assert _node0_files(data_dir) == [layer["digest"]]


def test_gzip_one_pass_without_staging_is_infeasible_and_sends_nothing(client):
    """只够读一遍、暂存又为 0：凑不齐发送所需，不发。"""
    c, data_dir = client
    layer = _layer(c)
    req = _gzip_request(
        layer, max_registry_read_bytes=layer["size"], max_staged_bytes=0
    )
    body = c.post("/api/v1/rounds", json=req).json()

    assert body["status"] == "infeasible"
    assert body["plan"] == []
    assert body["sources"]["registry"]["sent"] == 0
    assert _node0_files(data_dir) == []
    # 发前计量仍如实报告读了这一遍、暂存 0
    assert body["attempts"][-1]["registry_read_bytes"] == layer["size"]
    assert body["attempts"][-1]["staging_peak_bytes"] == 0
    assert body["gzip_attempts"][-1]["wire_bytes_sent"] == 0


def test_gzip_read_limit_below_one_pass_sends_nothing(client):
    c, data_dir = client
    layer = _layer(c)
    req = _gzip_request(
        layer, max_registry_read_bytes=layer["size"] - 1, max_staged_bytes=1000
    )
    body = c.post("/api/v1/rounds", json=req).json()

    assert body["status"] == "infeasible"
    assert body["sources"]["registry"]["sent"] == 0
    assert _node0_files(data_dir) == []
    assert body["attempts"][-1]["registry_read_bytes"] == 0


@pytest.mark.parametrize("deficit", [1, 0])
def test_gzip_send_budget_checked_against_full_wire_length(client, deficit):
    """发前按完整 gzip 长度核对发送余额：少 1 字节不发，正好够则发。"""
    c, data_dir = client
    layer = _layer(c)
    wire = gzip_size(_payload(c, data_dir, layer))
    req = _gzip_request(
        layer,
        caps={"registry": wire - deficit},
        max_registry_read_bytes=layer["size"],
        max_staged_bytes=wire,
    )
    body = c.post("/api/v1/rounds", json=req).json()

    if deficit:
        assert body["status"] == "infeasible"
        assert body["sources"]["registry"]["sent"] == 0
        assert _node0_files(data_dir) == []
        assert "完整 gzip 正文" in body["note"]
    else:
        assert body["status"] == "completed"
        assert body["sources"]["registry"]["sent"] == wire
        assert body["sources"]["registry"]["remaining"] == 0
        assert _node0_files(data_dir) == [layer["digest"]]


def test_gzip_streamed_send_budget_is_checked_before_send(client):
    """流式模式下也先算完整长度再核对，额度不够时连流式发送都不会开始。"""
    c, data_dir = client
    layer = _layer(c)
    wire = gzip_size(_payload(c, data_dir, layer))
    req = _gzip_request(
        layer,
        caps={"registry": wire - 1},
        max_registry_read_bytes=2 * layer["size"],
        max_staged_bytes=0,
    )
    body = c.post("/api/v1/rounds", json=req).json()

    assert body["status"] == "infeasible"
    assert body["gzip_attempts"][-1]["wire_bytes_sent"] == 0
    # 只有发前计量的那一遍读取，没有进入流式发送
    assert body["attempts"][-1]["registry_read_bytes"] == layer["size"]
    assert _node0_files(data_dir) == []


def test_gzip_interrupt_discards_partial_then_retry_keeps_mode_and_remaining_budget(client):
    c, data_dir = client
    layer = _layer(c)
    wire = gzip_size(_payload(c, data_dir, layer))
    req = _gzip_request(
        layer,
        caps={"registry": wire + 20},
        max_registry_read_bytes=2 * layer["size"],
        max_staged_bytes=0,
        interrupt={"transfer_index": 0, "fail_after_bytes": 10},
    )
    first = c.post("/api/v1/rounds", json=req).json()
    assert first["status"] == "interrupted"
    assert first["sources"]["registry"]["sent"] == 10
    # 接收端半成品丢弃，不留 .part，也没有发布文件
    assert _node0_files(data_dir) == []

    retry = c.post("/api/v1/rounds/retry", json={}).json()
    assert retry["status"] == "completed", retry["note"]
    assert retry["mode"] == "gzip"
    # 沿用原模式；本轮剩余发送余额 = wire+20-10，足够发完整 gzip
    assert retry["sources"]["registry"]["sent"] == 10 + wire
    assert _node0_files(data_dir) == [layer["digest"]]
    assert os.path.getsize(
        os.path.join(data_dir, "nodes/node-0/blobs", layer["digest"])
    ) == layer["size"]
    # 两次尝试的实读字节与暂存峰值都保留
    assert len(retry["attempts"]) == 2
    # 两次尝试都走流式（暂存上限 0）：发前计量 + 流式发送各读一遍
    assert [a["registry_read_bytes"] for a in retry["attempts"]] == [
        2 * layer["size"],
        2 * layer["size"],
    ]
    assert [a["staging_peak_bytes"] for a in retry["attempts"]] == [0, 0]


def test_gzip_retry_after_interrupt_with_exhausted_send_budget_does_not_send(client):
    c, data_dir = client
    layer = _layer(c)
    wire = gzip_size(_payload(c, data_dir, layer))
    req = _gzip_request(
        layer,
        caps={"registry": wire},
        max_registry_read_bytes=2 * layer["size"],
        max_staged_bytes=0,
        interrupt={"transfer_index": 0, "fail_after_bytes": 10},
    )
    assert c.post("/api/v1/rounds", json=req).json()["status"] == "interrupted"
    retry = c.post("/api/v1/rounds/retry", json={}).json()
    assert retry["status"] == "infeasible"
    assert retry["sources"]["registry"]["sent"] == 10
    assert _node0_files(data_dir) == []


def test_gzip_staged_retry_reuses_staging_limit(client):
    """暂存模式断流后重试仍走暂存路径（暂存上限按每次尝试独立计算）。"""
    c, data_dir = client
    layer = _layer(c)
    wire = gzip_size(_payload(c, data_dir, layer))
    req = _gzip_request(
        layer,
        caps={"registry": wire + 20},
        max_registry_read_bytes=layer["size"],
        max_staged_bytes=wire,
        interrupt={"transfer_index": 0, "fail_after_bytes": 10},
    )
    assert c.post("/api/v1/rounds", json=req).json()["status"] == "interrupted"
    retry = c.post("/api/v1/rounds/retry", json={}).json()
    assert retry["status"] == "completed"
    assert retry["gzip_attempts"][-1]["mode"] == "staged"
    assert retry["gzip_attempts"][-1]["staging_peak_bytes"] == wire
    assert retry["sources"]["registry"]["sent"] == 10 + wire


def test_gzip_receiver_rejects_corrupted_wire(client):
    """接收端还原：截断/篡改的 gzip 过不了长度或 SHA-256 校验。"""
    c, data_dir = client
    layer = _layer(c)

    from app.main import app as fastapi_app

    store = fastapi_app.state.store
    payload = _payload(c, data_dir, layer)
    comp = zlib.compressobj(9, zlib.DEFLATED, 31)
    good = comp.compress(payload) + comp.flush()
    part = os.path.join(data_dir, "nodes/node-0/blobs", layer["digest"] + ".part")
    raw_out = part + ".restore"

    def check(data):
        with open(part, "wb") as fh:
            fh.write(data)
        try:
            return store.restore_gzip_part(part, raw_out, layer["digest"], layer["size"])
        finally:
            os.remove(part)
            if os.path.exists(raw_out):
                os.remove(raw_out)

    assert check(good) is True
    assert check(good[:-1]) is False  # 截断：解压未到 eof
    assert check(good + b"x") is False  # 尾部多余字节
    tampered = bytearray(good)
    tampered[12] ^= 0xFF
    assert check(bytes(tampered)) is False  # 正文被改，SHA-256 不符
    # 把另一层的内容伪装成本层：长度可能对，摘要必定不符
    other = _payload(c, data_dir, _layer(c, 1))
    comp2 = zlib.compressobj(9, zlib.DEFLATED, 31)
    assert check(comp2.compress(other) + comp2.flush()) is False


def test_gzip_store_rejects_bad_wire_and_publishes_nothing(client):
    """端到端：线格式被截断时接收端还原失败，抛错且目标不出现已发布文件或残留。"""
    c, data_dir = client
    layer = _layer(c)
    from app.errors import PreheatError
    from app.main import app as fastapi_app

    store = fastapi_app.state.store
    payload = _payload(c, data_dir, layer)
    comp = zlib.compressobj(9, zlib.DEFLATED, 31)
    wire = comp.compress(payload) + comp.flush()

    class Truncating:
        # 冒充发前计量结果：发送时只给出被截断的线格式
        staged_body = wire[:-3]
        mode = "staged"

    with pytest.raises(PreheatError):
        store.gzip_transfer(
            destination="node-0",
            digest=layer["digest"],
            size=layer["size"],
            premeasured=Truncating(),
        )
    assert _node0_files(data_dir) == []


def test_gzip_mode_rejects_non_single_layer_and_node_only_direction(client):
    c, _ = client
    layers = c.get("/api/v1/samples").json()["layers"]
    multi = {
        "layers": layers[:2],
        "target_node": "node-0",
        "direction": "registry_to_node",
        "caps": {"registry": 1000},
        "mode": "gzip",
    }
    assert c.post("/api/v1/rounds", json=multi).status_code == 400

    node_only = _gzip_request(layers[0], direction="node_to_node")
    assert c.post("/api/v1/rounds", json=node_only).status_code == 400


def test_gzip_idempotent_when_layer_already_present(client):
    c, data_dir = client
    layer = _layer(c)
    req = _gzip_request(
        layer, max_registry_read_bytes=layer["size"], max_staged_bytes=1000
    )
    first = c.post("/api/v1/rounds", json=req).json()
    assert first["status"] == "completed"
    second = c.post("/api/v1/rounds", json=req).json()
    assert second["status"] == "completed"
    # 已在目标：计划为空、不读仓库、不发、不扣账
    assert second["plan"] == []
    assert second["sources"]["registry"]["sent"] == 0
    assert second["gzip_attempts"][-1]["status"] == "completed"
    assert _node0_files(data_dir) == [layer["digest"]]


def test_status_reports_gzip_limits_and_attempts(client):
    c, data_dir = client
    layer = _layer(c)
    wire = gzip_size(_payload(c, data_dir, layer))
    req = _gzip_request(
        layer, max_registry_read_bytes=layer["size"], max_staged_bytes=wire
    )
    c.post("/api/v1/rounds", json=req)
    status = c.get("/api/v1/status").json()
    assert status["mode"] == "gzip"
    assert status["max_registry_read_bytes"] == layer["size"]
    assert status["max_staged_bytes"] == wire
    assert status["gzip_attempts"][-1]["registry_read_bytes"] == layer["size"]
    assert status["gzip_attempts"][-1]["staging_peak_bytes"] == wire
