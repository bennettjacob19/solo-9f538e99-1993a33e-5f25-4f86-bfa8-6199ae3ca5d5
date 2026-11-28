"""FastAPI 入口：镜像层预热服务。

路由：
* POST /api/v1/rounds                提交一轮预热（至多 5 层；无解不传文件）
* POST /api/v1/rounds/retry          中断后重试（带 copy_id 操作试验副本，省略操作原环境）
* GET  /api/v1/status                查询状态（同上，可用 copy_id 切换环境）
* POST /api/v1/admin/reset           清空节点（同上；两边互不影响）
* POST /api/v1/copies                从当前中断轮次创建试验副本（带两项创建预算）
* GET  /api/v1/copies                列出试验副本及创建时的实际峰值
* GET  /api/v1/samples               查看样例层与四组可直接试传的请求体
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse

from .copies import CopyService
from .errors import PreheatError
from .models import (
    CopyCreateRequest,
    CopyCreateResponse,
    CopyListResponse,
    InterruptSpec,
    RoundRequest,
    RoundResponse,
    StatusResponse,
)
from .samples import ensure_samples, sample_requests, write_sample_catalog
from .state import RoundManager
from .store import LocalStore


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 在 lifespan 内读取环境变量，便于测试通过 monkeypatch 切换数据目录
    data_dir = os.environ.get("PREHEAT_DATA_DIR", "/data")
    node_count = int(os.environ.get("PREHEAT_NODE_COUNT", "4"))
    store = LocalStore(data_dir, node_count=node_count)
    manifest = ensure_samples(store)
    write_sample_catalog(os.path.join(data_dir, "samples.json"), manifest)
    app.state.data_dir = data_dir
    app.state.store = store
    app.state.manifest = manifest
    app.state.manager = RoundManager(store)
    copies = CopyService(data_dir, node_count, app.state.manager)
    copies.load_on_startup()
    app.state.copies = copies
    yield


app = FastAPI(
    title="镜像层预热服务",
    description=(
        "用本地目录模拟镜像仓库与最多 4 个节点。提交至多 5 个层的 SHA-256 与字节数、"
        "目标节点、允许的传输方向，以及仓库和各节点的本轮发送字节上限；"
        "服务在额度内规划并执行真实文件传输，支持断流中断与按剩余额度重试。"
        "另支持从中断现场开独立试验副本（/api/v1/copies），副本与原环境各自清空/重试、互不影响。"
    ),
    version="1.1.0",
    lifespan=lifespan,
)


@app.exception_handler(PreheatError)
async def preheat_error_handler(request: Request, exc: PreheatError) -> JSONResponse:
    return JSONResponse(
        status_code=400,
        content={"error": exc.code, "detail": str(exc)},
    )


def _manager_for(request: Request, copy_id: int | None) -> RoundManager:
    """copy_id 省略时返回原环境管理器；给定时返回对应试验副本的管理器。"""
    if copy_id is None:
        return request.app.state.manager
    return request.app.state.copies.require(copy_id).manager


@app.post("/api/v1/rounds", response_model=RoundResponse, tags=["预热轮次"])
async def submit_round(body: RoundRequest, copy_id: int | None = Query(default=None)) -> RoundResponse:
    """开启一轮预热。校验通过且额度内可解时实际传文件；无解时报告缺层且不传文件。

    新轮次只能提交到原环境（copy_id 省略）；试验副本固定的是中断现场，
    对副本只能重试或清空。
    """
    if copy_id is not None:
        raise PreheatError("试验副本固定了中断轮次，不能提交新轮次；请对副本调用重试或清空接口")
    manager: RoundManager = app.state.manager
    return await manager.submit(body)


@app.post("/api/v1/rounds/retry", response_model=RoundResponse, tags=["预热轮次"])
async def retry_round(
    request: Request,
    copy_id: int | None = Query(default=None, description="副本号；省略时重试原环境当前轮"),
) -> RoundResponse:
    """重试当前轮：保留已校验层，按各来源剩余额度重新规划；已发字节照计。

    请求体可省略（表示普通重试），也可再带一个 interrupt 模拟再次断流。
    带 ``copy_id`` 时只重试该试验副本，原环境的文件与轮次记录照旧。
    """
    raw = await request.body()
    payload = raw.strip()
    if not payload or payload == b"{}":
        interrupt = None
    else:
        interrupt = InterruptSpec.model_validate_json(payload)
    manager = _manager_for(request, copy_id)
    return await manager.retry(interrupt)


@app.get("/api/v1/status", response_model=StatusResponse, tags=["查询"])
async def get_status(
    request: Request,
    copy_id: int | None = Query(default=None, description="副本号；省略时查询原环境"),
) -> StatusResponse:
    """返回各节点是否备齐、缺哪些层，以及各来源本轮实发字节与剩余额度。"""
    manager = _manager_for(request, copy_id)
    return await manager.status()


@app.get("/api/v1/samples", tags=["样例"])
async def get_samples() -> dict:
    """样例层清单与四组可直接复制到 /api/v1/rounds 的请求体。"""
    manifest: list[dict] = app.state.manifest
    return {
        "layers": manifest,
        "requests": sample_requests(manifest),
        "hint": "把 requests.<name> 的内容作为 POST /api/v1/rounds 的请求体即可",
    }


@app.post("/api/v1/copies", response_model=CopyCreateResponse, tags=["试验副本"])
async def create_copy(body: CopyCreateRequest) -> CopyCreateResponse:
    """从原环境**当前中断轮次**开一个独立试验副本。

    固定创建时点的仓库文件、节点缓存、轮次请求、各来源实发字节与尝试记录。
    两项预算（新增文件条目数、新增正文字节）在创建时填写，返回两项实际峰值
    （临时文件与元数据正文也计入；硬链接复用盘上已有正文不算新增正文）。
    超预算或创建失败时原环境照旧，且不留下可操作的副本。
    """
    copies: CopyService = app.state.copies
    return await copies.create_copy(
        max_new_entries=body.max_new_entries,
        max_new_body_bytes=body.max_new_body_bytes,
    )


@app.get("/api/v1/copies", response_model=CopyListResponse, tags=["试验副本"])
async def list_copies() -> CopyListResponse:
    """列出全部试验副本及其创建预算、实际峰值与当前轮次状态。"""
    copies: CopyService = app.state.copies
    return CopyListResponse(copies=copies.describe())


@app.post("/api/v1/admin/reset", tags=["管理"])
async def reset(
    request: Request,
    wipe_registry: bool = False,
    copy_id: int | None = Query(default=None, description="副本号；省略时清空原环境"),
) -> dict:
    """清空节点；wipe_registry=true 时连仓库一起清（随后自动重建样例）。

    带 ``copy_id`` 时只清空该试验副本，另一边的文件与轮次记录照旧。
    """
    copies: CopyService = app.state.copies
    manager = _manager_for(request, copy_id)
    result = await manager.reset(wipe_registry)
    if wipe_registry:
        if copy_id is None:
            # 原环境仓库被清空后重新灌入样例，保证服务始终可演示
            app.state.manifest = ensure_samples(app.state.store)
        else:
            # 副本仓库同样重建样例，使副本在清空后仍可继续重试演练
            ensure_samples(copies.require(copy_id).store)
    result["copy_id"] = copy_id
    return result


@app.get("/health", tags=["运维"])
async def health() -> dict:
    return {"status": "ok"}
