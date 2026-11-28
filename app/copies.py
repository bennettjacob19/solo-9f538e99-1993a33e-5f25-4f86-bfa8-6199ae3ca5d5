"""试验副本（实验环境）：从中断现场复制出一套独立、可重试/清空的环境。

设计要点
--------
1. 副本固定**创建时点**的五项现场：
   仓库文件、各节点缓存（已校验 blob）、轮次请求、各来源实发字节、尝试记录。
2. 正文优先用 **硬链接**复用盘上已有 blob：复用已有正文不算新增正文，
   但硬链接在副本目录里是一个新目录项，仍计入“新增文件条目数”。
   跨设备无法硬链接时退回真实字节复制，复制的字节计入“新增正文字节”。
3. 两项预算在**创建过程**中实时计量，均含临时文件与元数据正文；
   超限立即中止，清理整个暂存目录，原环境不动、不留可操作副本。
4. 先在 ``.staging-<id>`` 暂存目录里构建，全部成功后原子改名为 ``copy-<id>``。
5. 轮次状态以 ``round.json`` 落盘，服务重启后扫描副本目录即可恢复，
   已成功的重试与清空继续生效，仍用同一副本号操作。

目录布局::

    <data_dir>/copies/
    ├── copy-1/
    │   ├── registry/blobs/<sha256>      # 硬链接或复制自原仓库
    │   ├── nodes/node-0/blobs/<sha256>  # 硬链接或复制自原节点缓存
    │   ├── round.json                   # 固定的轮次请求/记账/尝试记录
    │   └── meta.json                    # 预算与实际峰值
    └── .staging-*/                      # 构建中的暂存目录（失败即删，启动时清残留）
"""

from __future__ import annotations

import asyncio
import errno
import json
import os
import shutil
from dataclasses import dataclass
from datetime import datetime, timezone

from .errors import PreheatError
from .state import RoundManager
from .store import LocalStore

COPIES_DIRNAME = "copies"
STAGING_PREFIX = ".staging-"
COPY_PREFIX = "copy-"


class BudgetExceeded(PreheatError):
    """创建副本超出给定的文件条目数或正文字节预算。"""

    def __init__(self, message: str, kind: str):
        super().__init__(message, code="copy_budget_exceeded")
        self.kind = kind


class CreationMeter:
    """创建过程中的两项预算计量（含临时文件与元数据正文）。

    * ``entries``：副本暂存目录内新建的**文件条目数**（目录不计；临时 .part 也计）。
      删除暂存文件会回落，``peak_entries`` 记录过程中出现过的最大值。
    * ``body_bytes``：新建文件时实际**新写入的内容字节**（硬链接复用为 0）。
      同样记录峰值，删除后回落。
    """

    def __init__(self, max_entries: int, max_body_bytes: int):
        self.max_entries = max_entries
        self.max_body_bytes = max_body_bytes
        self.entries = 0
        self.body_bytes = 0
        self.peak_entries = 0
        self.peak_body_bytes = 0

    def _bump(self) -> None:
        if self.entries > self.peak_entries:
            self.peak_entries = self.entries
        if self.body_bytes > self.peak_body_bytes:
            self.peak_body_bytes = self.body_bytes

    def add_entry(self) -> None:
        if self.entries + 1 > self.max_entries:
            raise BudgetExceeded(
                f"新增文件条目数将达到 {self.entries + 1}，超过上限 {self.max_entries}；"
                "副本未创建，原环境不受影响",
                kind="entries",
            )
        self.entries += 1
        self._bump()

    def add_body_bytes(self, n: int) -> None:
        if n <= 0:
            return
        if self.body_bytes + n > self.max_body_bytes:
            raise BudgetExceeded(
                f"新增正文字节将达到 {self.body_bytes + n}，超过上限 {self.max_body_bytes}；"
                "副本未创建，原环境不受影响",
                kind="body_bytes",
            )
        self.body_bytes += n
        self._bump()

    def remove_entry(self, body_bytes: int = 0) -> None:
        self.entries = max(0, self.entries - 1)
        self.body_bytes = max(0, self.body_bytes - body_bytes)


def _fsync_dir(path: str) -> None:
    flags = os.O_RDONLY
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write_text(path: str, text: str, meter: CreationMeter) -> None:
    """先写临时文件再原子改名；临时文件与正文都计入两项预算。"""
    directory = os.path.dirname(path)
    tmp_path = f"{path}.part"
    data = text.encode("utf-8")
    meter.add_entry()
    meter.add_body_bytes(len(data))
    try:
        with open(tmp_path, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
        _fsync_dir(directory)
    except BaseException:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        meter.remove_entry(len(data))
        raise


def _write_meta_once(path: str, meta: dict, meter: CreationMeter) -> None:
    """写 meta.json，且让其中记录的峰值把 meta.json 自身（含其临时文件）也算进去。

    每轮都从写入 meta 之前的同一基础计量状态出发，完整模拟一次
    “新增一个条目 + 元数据正文”，直到峰值数字收敛（不动点），
    再按收敛结果做一次真实原子写入，保证落盘值与创建响应返回的实际峰值一致。
    """
    base_entries = meter.entries
    base_body = meter.body_bytes
    base_peak_entries = meter.peak_entries
    base_peak_body = meter.peak_body_bytes

    draft = dict(meta)
    stable = False
    final_length = 0
    for _ in range(8):
        length = len(json.dumps(draft, ensure_ascii=False, indent=2).encode("utf-8"))
        probe_entries = max(base_peak_entries, base_entries + 1)
        probe_body = max(base_peak_body, base_body + length)
        next_draft = dict(draft)
        next_draft["peak_new_entries"] = probe_entries
        next_draft["peak_new_body_bytes"] = probe_body
        if (
            probe_entries == draft.get("peak_new_entries")
            and probe_body == draft.get("peak_new_body_bytes")
        ):
            stable = True
            final_length = length
            draft = next_draft
            break
        draft = next_draft

    if not stable:  # 理论上不可达：数字单调且有预算上界
        raise PreheatError("元数据峰值计算未收敛，副本未创建，原环境不受影响")

    # 收敛后的预算检查与真实写入（一次 .part 临时文件，与模拟口径完全一致）
    meter.add_entry()
    meter.add_body_bytes(final_length)
    try:
        _atomic_write_text(
            path,
            json.dumps(draft, ensure_ascii=False, indent=2),
            _NullMeter(),
        )
    except BaseException:
        meter.remove_entry(final_length)
        raise


class _NullMeter:
    """已在外部完成计量时，原子写入内部不再重复计数。"""

    def add_entry(self) -> None:
        pass

    def add_body_bytes(self, n: int) -> None:
        pass

    def remove_entry(self, body_bytes: int = 0) -> None:
        pass


def _link_or_copy(src: str, dst: str, meter: CreationMeter) -> None:
    """把盘上已有正文接入副本：优先硬链接（不新增正文），跨设备则真实复制。

    无论哪种方式，副本目录里都多一个文件条目。
    """
    meter.add_entry()
    try:
        os.link(src, dst)
        return
    except OSError as exc:
        if exc.errno not in (errno.EXDEV, errno.EPERM, errno.EMLINK, errno.EOPNOTSUPP):
            meter.remove_entry()
            raise
    # 退回真实字节复制：新写入的字节计入正文预算
    try:
        size = os.path.getsize(src)
        meter.add_body_bytes(size)
        try:
            with open(src, "rb") as fin, open(dst, "wb") as fout:
                shutil.copyfileobj(fin, fout, length=1024 * 1024)
                fout.flush()
                os.fsync(fout.fileno())
        except BaseException:
            if os.path.exists(dst):
                os.remove(dst)
            meter.remove_entry(size)
            raise
    except BaseException:
        meter.remove_entry()
        raise


@dataclass
class CopyHandle:
    copy_id: int
    root: str
    store: LocalStore
    manager: RoundManager
    meta: dict


class CopyService:
    """管理试验副本的创建、路由与重启恢复。"""

    def __init__(self, data_dir: str, node_count: int, original_manager: RoundManager):
        self.data_dir = data_dir
        self.node_count = node_count
        self.copies_root = os.path.join(data_dir, COPIES_DIRNAME)
        os.makedirs(self.copies_root, exist_ok=True)
        self.original = original_manager
        self._copies: dict[int, CopyHandle] = {}
        # 与原 RoundManager 的锁分开：副本操作不阻塞原环境，反之亦然
        self._registry_lock = asyncio.Lock()

    # ---------- 启动恢复 ----------

    def load_on_startup(self) -> None:
        """扫描副本目录：清理暂存残留，恢复每个已提交副本的存储与轮次状态。"""
        for name in sorted(os.listdir(self.copies_root)):
            path = os.path.join(self.copies_root, name)
            if name.startswith(STAGING_PREFIX):
                shutil.rmtree(path, ignore_errors=True)
                continue
            if not (name.startswith(COPY_PREFIX) and os.path.isdir(path)):
                continue
            try:
                copy_id = int(name[len(COPY_PREFIX):])
            except ValueError:
                continue
            self._copies[copy_id] = self._open_copy(copy_id, path)

    def _open_copy(self, copy_id: int, root: str) -> CopyHandle:
        store = LocalStore(root, node_count=self.node_count)
        with open(os.path.join(root, "meta.json"), encoding="utf-8") as fh:
            meta = json.load(fh)
        round_path = os.path.join(root, "round.json")
        snapshot = None
        if os.path.isfile(round_path):
            with open(round_path, encoding="utf-8") as fh:
                snapshot = json.load(fh)

        def persist(data: dict, _root: str = root) -> None:
            self._persist_round(_root, data)

        manager = RoundManager(store, copy_id=copy_id, persist_cb=persist)
        manager.import_round(snapshot)
        return CopyHandle(copy_id=copy_id, root=root, store=store, manager=manager, meta=meta)

    @staticmethod
    def _persist_round(root: str, snapshot: dict | None) -> None:
        path = os.path.join(root, "round.json")
        tmp = f"{path}.part"
        payload = json.dumps(snapshot, ensure_ascii=False, indent=2)
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        _fsync_dir(root)

    # ---------- 路由 ----------

    def list_copy_ids(self) -> list[int]:
        return sorted(self._copies)

    def require(self, copy_id: int) -> CopyHandle:
        handle = self._copies.get(copy_id)
        if handle is None:
            raise PreheatError(
                f"试验副本 {copy_id} 不存在（重启后仍可用已创建的副本号；"
                f"当前副本: {self.list_copy_ids() or '无'}）"
            )
        return handle

    # ---------- 创建 ----------

    async def create_copy(self, max_new_entries: int, max_new_body_bytes: int) -> dict:
        """从原环境当前中断轮次开一个试验副本。

        固定同时点的仓库文件、节点缓存、轮次请求、实发字节与尝试记录；
        超预算或任何失败都回滚：原环境照旧，且不留下可操作副本。
        """
        async with self.original._lock:
            if not self.original.has_active_round():
                raise PreheatError(
                    "当前没有活动的中断轮次（已完成或已清空），无法开试验副本"
                )
            snapshot = self.original.export_round()

        async with self._registry_lock:
            copy_id = self._allocate_id()
            staging = os.path.join(self.copies_root, f"{STAGING_PREFIX}{copy_id}")
            final_root = os.path.join(self.copies_root, f"{COPY_PREFIX}{copy_id}")
            if os.path.exists(staging) or os.path.exists(final_root):
                raise PreheatError(f"副本 {copy_id} 的目录已存在，拒绝覆盖")
            os.makedirs(staging)

            meter = CreationMeter(max_new_entries, max_new_body_bytes)
            try:
                self._build_snapshot(staging, meter)
                # 固定轮次现场（请求/实发字节/尝试记录）
                _atomic_write_text(
                    os.path.join(staging, "round.json"),
                    json.dumps(snapshot, ensure_ascii=False, indent=2),
                    meter,
                )
                meta = {
                    "copy_id": copy_id,
                    "round_id": snapshot["round_id"],
                    "status": snapshot["status"],
                    "target_node": snapshot["request"]["target_node"],
                    "max_new_entries": max_new_entries,
                    "max_new_body_bytes": max_new_body_bytes,
                    "peak_new_entries": meter.peak_entries,
                    "peak_new_body_bytes": meter.peak_body_bytes,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                    "note": "硬链接复用盘上已有正文不计新增正文；条目数含元数据与临时文件",
                }
                _write_meta_once(os.path.join(staging, "meta.json"), meta, meter)
            except BudgetExceeded:
                shutil.rmtree(staging, ignore_errors=True)
                raise
            except BaseException:
                shutil.rmtree(staging, ignore_errors=True)
                raise

            # 全部构建成功后原子提交，副本自此可操作
            os.replace(staging, final_root)
            _fsync_dir(self.copies_root)
            handle = self._open_copy(copy_id, final_root)
            self._copies[copy_id] = handle
            return {
                "copy_id": copy_id,
                "round_id": snapshot["round_id"],
                "status": snapshot["status"],
                "max_new_entries": max_new_entries,
                "max_new_body_bytes": max_new_body_bytes,
                "peak_new_entries": meter.peak_entries,
                "peak_new_body_bytes": meter.peak_body_bytes,
                "note": meta["note"],
            }

    def _allocate_id(self) -> int:
        existing = {0}
        for name in os.listdir(self.copies_root):
            if name.startswith(COPY_PREFIX):
                try:
                    existing.add(int(name[len(COPY_PREFIX):]))
                except ValueError:
                    continue
            if name.startswith(STAGING_PREFIX):
                try:
                    existing.add(int(name[len(STAGING_PREFIX):]))
                except ValueError:
                    continue
        return max(existing) + 1

    def _build_snapshot(self, staging: str, meter: CreationMeter) -> None:
        """复制仓库与各节点在当前时点持有的已校验 blob。"""
        store: LocalStore = self.original.store

        def mirror(holder_dir: str, dst_dir: str) -> None:
            os.makedirs(dst_dir, exist_ok=True)
            for name in sorted(os.listdir(holder_dir)):
                src = os.path.join(holder_dir, name)
                if not os.path.isfile(src):
                    continue
                _link_or_copy(src, os.path.join(dst_dir, name), meter)

        mirror(store.registry_dir, os.path.join(staging, "registry", "blobs"))
        for node_id in store.node_ids:
            mirror(
                store.node_dirs[node_id],
                os.path.join(staging, "nodes", node_id, "blobs"),
            )

    # ---------- 清单 ----------

    def describe(self) -> list[dict]:
        result: list[dict] = []
        for copy_id in self.list_copy_ids():
            handle = self._copies[copy_id]
            meta = dict(handle.meta)
            snapshot_path = os.path.join(handle.root, "round.json")
            status = None
            target = None
            if os.path.isfile(snapshot_path):
                with open(snapshot_path, encoding="utf-8") as fh:
                    snapshot = json.load(fh)
                if snapshot:
                    status = snapshot["status"]
                    target = snapshot["request"]["target_node"]
            result.append(
                {
                    "copy_id": copy_id,
                    "round_id": meta["round_id"],
                    "status": status,
                    "target_node": target,
                    "max_new_entries": meta["max_new_entries"],
                    "max_new_body_bytes": meta["max_new_body_bytes"],
                    "peak_new_entries": meta["peak_new_entries"],
                    "peak_new_body_bytes": meta["peak_new_body_bytes"],
                    "created_at": meta["created_at"],
                    "note": meta.get("note"),
                }
            )
        return result
