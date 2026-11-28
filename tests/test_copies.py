"""试验副本（实验环境）端到端测试。

覆盖：
* 中断现场开副本，固定仓库文件/节点缓存/请求/实发字节/尝试记录；
* 两项创建预算与实际峰值（临时文件、元数据计入；硬链接复用正文不新增正文）；
* 超预算回滚：原环境照旧、不留可操作副本；
* 带 copy_id 的重试/清空只作用于副本，原环境不受影响；
* 重启后用同一副本号继续操作，已成功的重试与清空仍生效；
* 原环境清空后，仍可用副本继续重试（任务要求的实跑路径）。
"""

from __future__ import annotations

import json
import os
import tempfile

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(monkeypatch):
    tmpdir = tempfile.mkdtemp(prefix="preheat-copy-test-")
    monkeypatch.setenv("PREHEAT_DATA_DIR", tmpdir)
    monkeypatch.setenv("PREHEAT_NODE_COUNT", "4")

    from app.main import app

    with TestClient(app) as c:
        yield c, tmpdir


def _samples(c):
    data = c.get("/api/v1/samples").json()
    return data["layers"], data["requests"]


def _interrupted_round(c, requests):
    resp = c.post("/api/v1/rounds", json=requests["4_interrupt"])
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["status"] == "interrupted"
    return body


def _blob_dir(data_dir, holder):
    if holder == "registry":
        return os.path.join(data_dir, "registry", "blobs")
    return os.path.join(data_dir, "nodes", holder, "blobs")


def test_create_copy_from_infeasible_active_round(client):
    """无解轮次仍是活动轮次：可开副本固定现场，副本内重试结论与原环境一致。"""
    c, _ = client
    _, requests = _samples(c)
    body = c.post("/api/v1/rounds", json=requests["3_infeasible"]).json()
    assert body["status"] == "infeasible"
    assert c.get("/api/v1/status").json()["active"] is True

    info = c.post(
        "/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000}
    ).json()
    copy_id = info["copy_id"]
    assert info["status"] == "infeasible"
    status = c.get("/api/v1/status", params={"copy_id": copy_id}).json()
    assert status["status"] == "infeasible"
    # 额度未变，重试仍然无解
    retry = c.post("/api/v1/rounds/retry", params={"copy_id": copy_id}, json={}).json()
    assert retry["status"] == "infeasible"
    assert retry["plan"] == []


def test_create_copy_requires_active_interrupted_round(client):
    c, _ = client
    _, requests = _samples(c)
    # 没有活动轮次
    resp = c.post("/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000})
    assert resp.status_code == 400
    assert resp.json()["error"] == "preheat_error"

    # 完成态的轮次也不能开副本
    c.post("/api/v1/rounds", json=requests["1_direct"])
    resp = c.post("/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000})
    assert resp.status_code == 400


def test_create_copy_snapshots_scene_and_reports_peaks(client):
    c, data_dir = client
    layers, requests = _samples(c)
    body = _interrupted_round(c, requests)
    registry_sent = body["sources"]["registry"]["sent"]
    assert registry_sent == 50

    resp = c.post(
        "/api/v1/copies",
        json={"max_new_entries": 100, "max_new_body_bytes": 100000},
    )
    assert resp.status_code == 200, resp.text
    info = resp.json()
    copy_id = info["copy_id"]
    assert info["status"] == "interrupted"
    assert info["round_id"] == body["round_id"]

    # 现场：5 个仓库 blob + round.json + meta.json = 7 个新增文件条目
    # （中断轮次在节点上没有留下任何 blob；临时文件已删）
    assert info["peak_new_entries"] == 7
    # 硬链接复用盘上已有正文 -> 新增正文只有两个 JSON 元数据
    assert info["peak_new_body_bytes"] > 0
    copy_root = os.path.join(data_dir, "copies", f"copy-{copy_id}")
    json_bytes = sum(
        os.path.getsize(os.path.join(copy_root, name)) for name in ("round.json", "meta.json")
    )
    assert info["peak_new_body_bytes"] == json_bytes

    # 落盘 meta 记录的峰值与创建响应完全一致（含 meta.json 自身及其临时文件）
    with open(os.path.join(copy_root, "meta.json"), encoding="utf-8") as fh:
        persisted_meta = json.load(fh)
    assert persisted_meta["peak_new_entries"] == info["peak_new_entries"]
    assert persisted_meta["peak_new_body_bytes"] == info["peak_new_body_bytes"]

    # 副本仓库内容与原仓库逐字节一致，且为硬链接（同 inode，复用已有正文）
    for item in layers:
        src = os.path.join(data_dir, "registry", "blobs", item["digest"])
        dst = os.path.join(copy_root, "registry", "blobs", item["digest"])
        assert os.path.isfile(dst)
        assert os.path.getsize(dst) == item["size"]
        assert os.stat(src).st_ino == os.stat(dst).st_ino

    # 副本状态固定了同一时点：实发 50 字节、一次中断尝试
    status = c.get("/api/v1/status", params={"copy_id": copy_id}).json()
    assert status["status"] == "interrupted"
    assert status["copy_id"] == copy_id
    assert status["sources"]["registry"]["sent"] == 50
    assert len(status["attempts"]) == 1
    assert status["attempts"][0]["status"] == "interrupted"
    # 原环境状态不受影响
    orig = c.get("/api/v1/status").json()
    assert orig["copy_id"] is None
    assert orig["sources"]["registry"]["sent"] == 50
    assert len(orig["attempts"]) == 1


def test_copy_retry_is_independent_from_original(client):
    c, data_dir = client
    layers, requests = _samples(c)
    _interrupted_round(c, requests)
    copy_id = c.post(
        "/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000}
    ).json()["copy_id"]
    total = sum(item["size"] for item in layers)

    # 在副本里重试成功
    retry = c.post("/api/v1/rounds/retry", params={"copy_id": copy_id}, json={})
    assert retry.status_code == 200, retry.text
    rbody = retry.json()
    assert rbody["status"] == "completed"
    assert rbody["copy_id"] == copy_id
    assert rbody["sources"]["registry"]["sent"] == 50 + total
    assert len(rbody["attempts"]) == 2
    copy_node0 = os.path.join(data_dir, "copies", f"copy-{copy_id}", "nodes/node-0/blobs")
    assert len(os.listdir(copy_node0)) == 5

    # 原环境仍是中断现场：节点为空、记账 50、仅一次尝试
    orig = c.get("/api/v1/status").json()
    assert orig["status"] == "interrupted"
    assert orig["sources"]["registry"]["sent"] == 50
    assert len(orig["attempts"]) == 1
    assert os.listdir(os.path.join(data_dir, "nodes/node-0/blobs")) == []

    # 完成后的副本不能再重试
    again = c.post("/api/v1/rounds/retry", params={"copy_id": copy_id}, json={})
    assert again.status_code == 400


def test_copy_reset_does_not_touch_original(client):
    c, data_dir = client
    _, requests = _samples(c)
    _interrupted_round(c, requests)
    copy_id = c.post(
        "/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000}
    ).json()["copy_id"]

    # 先在副本重试成功（副本节点有 5 个 blob）
    c.post("/api/v1/rounds/retry", params={"copy_id": copy_id}, json={})
    copy_node0 = os.path.join(data_dir, "copies", f"copy-{copy_id}", "nodes/node-0/blobs")
    assert len(os.listdir(copy_node0)) == 5

    # 清空副本节点
    resp = c.post("/api/v1/admin/reset", params={"copy_id": copy_id})
    assert resp.status_code == 200
    assert resp.json()["copy_id"] == copy_id
    assert os.listdir(copy_node0) == []
    # 副本轮次记录被清空
    assert c.get("/api/v1/status", params={"copy_id": copy_id}).json()["active"] is False
    # 清单中该副本的轮次状态显示为空
    listing = c.get("/api/v1/copies").json()["copies"]
    entry = next(item for item in listing if item["copy_id"] == copy_id)
    assert entry["status"] is None and entry["target_node"] is None
    # 副本仓库样例仍在
    assert len(os.listdir(os.path.join(data_dir, "copies", f"copy-{copy_id}", "registry/blobs"))) == 5

    # 原环境照旧：仍是中断轮次，原节点目录、原仓库都没动
    orig = c.get("/api/v1/status").json()
    assert orig["status"] == "interrupted"
    assert len(os.listdir(os.path.join(data_dir, "registry/blobs"))) == 5


def test_original_reset_does_not_touch_copy(client):
    c, data_dir = client
    _, requests = _samples(c)
    _interrupted_round(c, requests)
    copy_id = c.post(
        "/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000}
    ).json()["copy_id"]

    c.post("/api/v1/admin/reset")
    # 原环境轮次清空、节点清空
    assert c.get("/api/v1/status").json()["active"] is False
    assert os.listdir(os.path.join(data_dir, "nodes/node-0/blobs")) == []
    # 副本轮次与文件照旧
    copy_status = c.get("/api/v1/status", params={"copy_id": copy_id}).json()
    assert copy_status["status"] == "interrupted"
    assert copy_status["sources"]["registry"]["sent"] == 50
    assert len(os.listdir(os.path.join(data_dir, "copies", f"copy-{copy_id}", "registry/blobs"))) == 5


def test_budget_entry_limit_rolls_back_without_leftover(client):
    c, data_dir = client
    _, requests = _samples(c)
    _interrupted_round(c, requests)

    # 条目预算给 3：连 5 个仓库 blob 都建不完 -> 拒绝
    resp = c.post("/api/v1/copies", json={"max_new_entries": 3, "max_new_body_bytes": 100000})
    assert resp.status_code == 400
    assert resp.json()["error"] == "copy_budget_exceeded"

    # 没有可操作副本，也没有暂存残留
    copies_dir = os.path.join(data_dir, "copies")
    assert c.get("/api/v1/copies").json()["copies"] == []
    assert not any(name.startswith(".staging-") for name in os.listdir(copies_dir))
    assert not any(name.startswith("copy-") for name in os.listdir(copies_dir))
    # 原环境照旧
    orig = c.get("/api/v1/status").json()
    assert orig["status"] == "interrupted"
    assert orig["sources"]["registry"]["sent"] == 50


def test_budget_body_bytes_limit_rolls_back(client):
    c, data_dir = client
    _, requests = _samples(c)
    _interrupted_round(c, requests)

    # 硬链接不新增正文，只有两个 JSON 元数据占正文；把正文预算压到 10 字节
    resp = c.post("/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 10})
    assert resp.status_code == 400
    assert resp.json()["error"] == "copy_budget_exceeded"
    copies_dir = os.path.join(data_dir, "copies")
    assert os.listdir(copies_dir) == []
    # 原环境照旧
    assert c.get("/api/v1/status").json()["status"] == "interrupted"


def test_unknown_copy_id_rejected(client):
    c, _ = client
    _, requests = _samples(c)
    _interrupted_round(c, requests)
    assert c.get("/api/v1/status", params={"copy_id": 99}).status_code == 400
    assert c.post("/api/v1/rounds/retry", params={"copy_id": 99}, json={}).status_code == 400
    assert c.post("/api/v1/admin/reset", params={"copy_id": 99}).status_code == 400
    # 副本上不允许提交新轮次
    assert (
        c.post(
            "/api/v1/rounds",
            params={"copy_id": 1},
            json=requests["1_direct"],
        ).status_code
        == 400
    )


def test_copy_survives_restart_with_same_id(client, monkeypatch):
    c, data_dir = client
    layers, requests = _samples(c)
    _interrupted_round(c, requests)
    info = c.post(
        "/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000}
    ).json()
    copy_id = info["copy_id"]
    total = sum(item["size"] for item in layers)

    # 重启前：副本里重试成功
    rbody = c.post("/api/v1/rounds/retry", params={"copy_id": copy_id}, json={}).json()
    assert rbody["status"] == "completed"
    assert rbody["sources"]["registry"]["sent"] == 50 + total

    # 模拟进程重启：重新走 lifespan
    from app.main import app

    with TestClient(app) as c2:
        # 同一副本号仍可操作，已成功的重试仍生效
        status = c2.get("/api/v1/status", params={"copy_id": copy_id}).json()
        assert status["status"] == "completed"
        assert status["active"] is False
        assert len(status["attempts"]) == 2
        assert status["sources"]["registry"]["sent"] == 50 + total
        listing = c2.get("/api/v1/copies").json()["copies"]
        assert len(listing) == 1 and listing[0]["copy_id"] == copy_id

        # 重启后清空副本也生效并持久化
        resp = c2.post("/api/v1/admin/reset", params={"copy_id": copy_id})
        assert resp.status_code == 200

    with TestClient(app) as c3:
        status = c3.get("/api/v1/status", params={"copy_id": copy_id}).json()
        assert status["active"] is False
        copy_node0 = os.path.join(data_dir, "copies", f"copy-{copy_id}", "nodes/node-0/blobs")
        assert os.listdir(copy_node0) == []


def test_original_cleared_then_retry_inside_copy(client):
    """任务要求的实跑路径：先清空原环境，再用副本完成重试。"""
    c, data_dir = client
    layers, requests = _samples(c)
    _interrupted_round(c, requests)
    copy_id = c.post(
        "/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000}
    ).json()["copy_id"]
    total = sum(item["size"] for item in layers)

    # 清空原环境（节点 + 轮次记录）
    c.post("/api/v1/admin/reset")
    assert c.get("/api/v1/status").json()["active"] is False
    assert os.listdir(os.path.join(data_dir, "nodes/node-0/blobs")) == []

    # 副本现场照旧，重试成功
    rbody = c.post("/api/v1/rounds/retry", params={"copy_id": copy_id}, json={}).json()
    assert rbody["status"] == "completed"
    assert rbody["sources"]["registry"]["sent"] == 50 + total
    copy_node0 = os.path.join(data_dir, "copies", f"copy-{copy_id}", "nodes/node-0/blobs")
    assert sorted(os.listdir(copy_node0)) == sorted(item["digest"] for item in layers)
    # 原环境节点仍然为空
    assert os.listdir(os.path.join(data_dir, "nodes/node-0/blobs")) == []


def test_copy_snapshots_node_caches_with_hardlinks(client):
    """节点上已校验的缓存 blob 也在同一时点固定进副本，且复用盘上正文（硬链接）。"""
    c, data_dir = client
    layers, requests = _samples(c)
    # 中转轮让 node-0 与 node-1 各持有 5 个 blob
    assert c.post("/api/v1/rounds", json=requests["2_relay"]).json()["status"] == "completed"
    # 再开一轮只含首层、目标 node-2 的中断轮
    one = layers[0]
    interrupted_req = {
        "layers": [{"digest": one["digest"], "size": one["size"]}],
        "target_node": "node-2",
        "direction": "both",
        "caps": {"registry": 9999, "node-0": 0, "node-1": 9999, "node-2": 0, "node-3": 0},
        "interrupt": {"transfer_index": 0, "fail_after_bytes": 40},
    }
    assert c.post("/api/v1/rounds", json=interrupted_req).json()["status"] == "interrupted"

    info = c.post(
        "/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000}
    ).json()
    copy_id = info["copy_id"]
    # 5 仓库 + node-0 5 + node-1 5 + round.json + meta.json = 17
    assert info["peak_new_entries"] == 17

    for holder in ("node-0", "node-1"):
        src_dir = os.path.join(data_dir, "nodes", holder, "blobs")
        dst_dir = os.path.join(
            data_dir, "copies", f"copy-{copy_id}", "nodes", holder, "blobs"
        )
        names = sorted(os.listdir(src_dir))
        assert sorted(os.listdir(dst_dir)) == names
        for name in names:
            assert os.stat(os.path.join(src_dir, name)).st_ino == os.stat(
                os.path.join(dst_dir, name)
            ).st_ino
    # 没有缓存的节点目录为空
    for holder in ("node-2", "node-3"):
        assert (
            os.listdir(
                os.path.join(data_dir, "copies", f"copy-{copy_id}", "nodes", holder, "blobs")
            )
            == []
        )
    status = c.get("/api/v1/status", params={"copy_id": copy_id}).json()
    assert status["sources"]["registry"]["sent"] == 40
    assert status["target_node"] == "node-2"


def test_copy_wipe_registry_reseeds_samples_without_touching_original(client):
    c, data_dir = client
    layers, requests = _samples(c)
    _interrupted_round(c, requests)
    copy_id = c.post(
        "/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000}
    ).json()["copy_id"]
    copy_root = os.path.join(data_dir, "copies", f"copy-{copy_id}")

    resp = c.post("/api/v1/admin/reset", params={"copy_id": copy_id, "wipe_registry": True})
    assert resp.status_code == 200
    # 副本节点与轮次清空，仓库样例已自动重建
    assert os.listdir(os.path.join(copy_root, "nodes/node-0/blobs")) == []
    assert sorted(os.listdir(os.path.join(copy_root, "registry/blobs"))) == sorted(
        item["digest"] for item in layers
    )
    # 原环境仓库与中断现场照旧
    assert len(os.listdir(os.path.join(data_dir, "registry/blobs"))) == 5
    orig = c.get("/api/v1/status").json()
    assert orig["status"] == "interrupted"
    assert orig["sources"]["registry"]["sent"] == 50


def test_multiple_copies_get_distinct_ids_and_independent_state(client):
    c, data_dir = client
    _, requests = _samples(c)
    _interrupted_round(c, requests)
    id1 = c.post(
        "/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000}
    ).json()["copy_id"]
    id2 = c.post(
        "/api/v1/copies", json={"max_new_entries": 100, "max_new_body_bytes": 100000}
    ).json()["copy_id"]
    assert id2 == id1 + 1

    # 只清空第一个副本
    c.post("/api/v1/admin/reset", params={"copy_id": id1})
    assert c.get("/api/v1/status", params={"copy_id": id1}).json()["active"] is False
    assert c.get("/api/v1/status", params={"copy_id": id2}).json()["status"] == "interrupted"
    # 第二个副本仍可重试
    rbody = c.post("/api/v1/rounds/retry", params={"copy_id": id2}, json={}).json()
    assert rbody["status"] == "completed"
