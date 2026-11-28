# 镜像层预热服务（FastAPI）

值班员在部署新镜像前，用本服务给指定节点**预先备齐镜像层**。服务用本地目录模拟一个镜像仓库
和最多 4 个节点，提供 FastAPI + Swagger UI（`/docs`），支持真实文件传输、分来源额度记账、
非目标节点中转、断流中断与按剩余额度重试，并可从中断现场开**独立试验副本**做清空/重试演练。

## 1. 模型与目录

```
<data_dir>/
├── registry/blobs/<sha256>      # 模拟镜像仓库，只出不进
├── nodes/
│   ├── node-0/blobs/<sha256>    # 4 个模拟节点（PREHEAT_NODE_COUNT 可调，1..4）
│   ├── node-1/blobs/...
│   └── ...
└── samples.json                 # 启动时生成的样例目录（层清单 + 可直接提交的请求体）
```

* 每个 blob 以 **SHA-256 内容摘要寻址**，文件名即摘要。
* 层写入节点后重新计算 SHA-256 并核对字节数；**只有校验通过的层才能被使用或转发**。
* 传输先写 `*.part` 临时文件，校验通过后原子改名；断流时临时文件直接删除（未收齐的层丢弃）。

## 2. 核心规则

| 规则 | 实现 |
| --- | --- |
| 单次至多 5 层 | pydantic `max_length=5`，摘要须为 64 位十六进制（可带 `sha256:` 前缀） |
| 目标节点 / 方向 | `target_node` + `direction`：`registry_to_node` / `node_to_node` / `both` |
| 分来源额度 | `caps` 为仓库和每个节点分别设置**本轮发送字节上限**；转发也消耗来源额度 |
| 只有校验通过的层可用 | 传输后校验字节数 + SHA-256，失败不留文件 |
| 非目标节点可中转 | 规划器允许把层先发给其他节点，再由其转发；可用 `blocked_links` 强制走中转 |
| 额度内有解才传文件 | 先 DFS 规划，无解时 `plan=[]`、所有来源 `sent=0`，报告缺层 |
| 中断模拟 | `interrupt` 指定某笔传输发出 N 字节后断流，半成品丢弃，已发字节照计 |
| 重试 | 保留节点上已校验的层，按**各来源剩余额度**重新规划；已发字节不退回 |
| 状态查询 | 各节点是否备齐、每层缺失原因、各来源 cap/sent/remaining、全部尝试记录 |

规划器（`app/planner.py`）是带备忘的 DFS：状态 = 各节点持有层集合 + 各来源剩余额度，
动作 = 把来源持有的某层发给尚缺该层且额度够整层的节点，直达目标优先、仓库直发优先。
规模 ≤5 层 ×4 节点时为精确求解，并设 20 万次展开上限兜底。

## 3. API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/rounds` | 提交一轮预热（请求体见下；仅原环境可提交新轮次） |
| POST | `/api/v1/rounds/retry?copy_id=` | 重试当前轮；空体 `{}` 表示普通重试，也可再带 `interrupt`；带副本号操作副本，省略操作原环境 |
| GET | `/api/v1/status?copy_id=` | 各节点备齐/缺层情况、各来源实发与剩余额度、尝试记录；副本号省略时查原环境 |
| GET | `/api/v1/samples` | 样例层清单与 4 组可直接复制提交的请求体 |
| POST | `/api/v1/copies` | 从**当前中断轮次**开一个独立试验副本（创建时填两项预算，返回两项实际峰值） |
| GET | `/api/v1/copies` | 列出全部试验副本、创建预算/实际峰值与当前轮次状态 |
| POST | `/api/v1/admin/reset?wipe_registry=false&copy_id=` | 清空节点（加参数连仓库一起清并自动重建样例）；带副本号只清副本 |
| GET | `/health` | 健康检查；交互式文档在 `/docs` |

提交请求体示例：

```json
{
  "layers": [
    {"digest": "sha256:96ec823f…（64 位）", "size": 128}
  ],
  "target_node": "node-0",
  "direction": "both",
  "caps": {"registry": 1496, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0},
  "blocked_links": [["registry", "node-0"]],
  "interrupt": {"transfer_index": 0, "fail_after_bytes": 50}
}
```

`blocked_links` 与 `interrupt` 均可省略。中断定位支持 `transfer_index`，或
`source` + `destination` 组合；都不给时默认打断第一笔。

## 3.1 试验副本（独立实验环境）

值班员想在不污染中断现场的前提下“试清空或重试”时，可从**当前中断轮次**复制一套独立环境。

### 固定的同时点现场

副本创建时把以下五项冻结在同一时点，之后与原环境再无瓜葛：

1. 仓库文件（`registry/blobs` 全部已校验 blob）
2. 各节点缓存（`nodes/node-*/blobs` 已校验 blob；半成品 `.part` 已在传输层丢弃，不会进入副本）
3. 轮次请求（layers / target_node / direction / caps / blocked_links）
4. 各来源**实发字节**（含中断时已照计的字节）
5. 全部**尝试记录**（attempts）

### 两项创建预算与实际峰值

`POST /api/v1/copies` 请求体：

```json
{"max_new_entries": 100, "max_new_body_bytes": 100000}
```

* `max_new_entries`：创建期间**新增文件条目数**上限（目录不计；blob、`round.json`、
  `meta.json` 以及写入过程中的 `*.part` 临时文件都算一个条目）。
* `max_new_body_bytes`：创建期间**新增正文字节**上限。副本优先用**硬链接**复用盘上已有
  blob 正文——复用已有正文不占新增正文，但硬链接在副本目录里仍是一个新条目；跨设备无法
  硬链接时退回真实字节复制，复制的字节才计入本项。两个 JSON 元数据的正文也计入。
* 响应（以及 `GET /api/v1/copies`、落盘 `meta.json`）返回两项**实际峰值**
  `peak_new_entries` / `peak_new_body_bytes`；临时文件存活期间会抬高峰值，删除后回落。
* **任一预算超限或创建失败：整个暂存目录回滚删除，原环境照旧，也不留下可操作的副本**
  （HTTP 400，`error=copy_budget_exceeded`）。构建先在 `copies/.staging-<id>` 中进行，
  全部成功后原子改名为 `copies/copy-<id>`。

### 带副本号的操作与隔离语义

* 状态查询、重试、清空三个接口加 `copy_id=<副本号>` 即作用于该副本；**省略副本号仍操作
  原环境**，老调用方无需改动。
* 副本与原环境（以及副本相互之间）各自清空或重试，另一边的文件和轮次记录照旧。
* 副本固定的是中断现场，**不能对副本提交新轮次**（`POST /rounds?copy_id=` 返回 400），
  只能重试或清空。
* 副本的轮次状态实时落盘到 `copies/copy-<id>/round.json`：**重启进程后用原副本号即可接着
  操作**，已成功的重试与清空仍然生效；启动时还会清理上次崩溃留下的暂存目录。

副本磁盘布局：

```
<data_dir>/copies/
└── copy-1/
    ├── registry/blobs/<sha256>     # 硬链接（或跨设备时复制）自原仓库
    ├── nodes/node-0/blobs/...      # 硬链接自原节点缓存
    ├── round.json                  # 固定的请求/实发字节/尝试记录，运行中持续更新
    └── meta.json                   # 创建预算与两项实际峰值
```

## 4. docker compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs ，数据落在命名卷 preheat-data
```

## 5. 本地直接运行（无 Docker 时）

```bash
# 依赖装到独立目录，不污染系统 Python
python3 -m pip install --target=.pylibs -r requirements.txt
PYTHONPATH=.pylibs:. PREHEAT_DATA_DIR=./run-data \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 一键演示四个场景（直达 / 中转 / 无解 / 中断重试）
bash scripts/demo.sh

# 试验副本演示（中断现场开副本 -> 超预算回滚 -> 清空原环境 -> 用副本重试）
bash scripts/demo_copies.sh

# 测试
PYTHONPATH=.pylibs:. python3 -m pytest
```

## 6. 实测结果（scripts/demo.sh 实跑）

样例层固定为 128 / 200 / 256 / 300 / 512 字节，合计 **1396 字节**。

1. **直达**：`registry → node-0` 五笔全部完成，node-0 `ready=true`；
   仓库实发 1396、剩余 100，四个节点转发均为 0。
2. **中转**（`blocked_links=[["registry","node-0"]]`，仓库与 node-1 额度各 1396）：
   计划为 10 笔（每层两跳 `registry→node-1→node-0`）；仓库实发 1396、node-1 转发实发 1396，
   node-0 与 node-1 均备齐，磁盘上两节点各 5 个 blob，文件名与 SHA-256 完全一致。
3. **无解**：仓库 cap=511（小于最大层 512），返回 `status=infeasible`、`plan=[]`、
   五个来源 `sent=0`，节点目录无任何新增文件，`missing_layers` 列出全部 5 层。
4. **中断 + 重试**：第一笔发 50 字节断流 → node-0 目录为空、无 `.part` 残留，
   仓库记账 50；`POST /retry` 空体重试成功，计划重新求解为 5 笔直达，
   仓库累计实发 **50 + 1396 = 1446**，剩余 50，attempts 记录两次尝试。
5. **重试时额度耗尽**（附加边界）：总 cap=1426、中断 50 字节后剩余 1376 < 1396，
   重试返回 `infeasible`、不传文件、记账保持 50 不重复扣。
6. **校验类错误**：非法摘要 / 超过 5 层 → 422；未知节点、字节数与仓库不符、无活动轮次重试 → 400。

### 试验副本实测（scripts/demo_copies.sh 与 pytest 实跑）

1. **创建与峰值**：中断现场（仓库 5 个 blob、节点无完整层）创建副本，实际峰值
   `peak_new_entries=7`（5 blob + `round.json` + `meta.json`）、
   `peak_new_body_bytes=2477`（仅两个 JSON 元数据；blob 全部硬链接复用，新增正文为 0）。
   响应、落盘 `meta.json`、重启后 `GET /api/v1/copies` 三处峰值一致；硬链接与原文件同 inode。
2. **超预算回滚**：条目上限 3（建第 4 个文件时超限）或正文上限 10 字节 → HTTP 400
   `copy_budget_exceeded`，`copies/` 下无 `copy-*`、无 `.staging-*` 残留，原环境仍为中断现场。
3. **隔离**：`POST /admin/reset` 清空原环境后，原轮次 `active=false`、节点为空；
   副本仍固定 sent=50、1 次尝试，`POST /retry?copy_id=1` 重试成功，累计实发
   **50 + 1396 = 1446**、attempts=2，副本 node-0 落齐 5 个 blob，原环境节点保持为空。
   反向清空副本同样不触及原环境。
4. **重启续用**：两次重启进程后，用同一副本号查询/清空均生效：已完成的重试（sent=1446、
   attempts=2）与已执行的清空（节点目录为空、轮次 `active=false`）都从 `round.json` 恢复。
5. **节点缓存固定**：中转后 node-0/node-1 各持 5 个 blob 再制造中断，副本快照共 17 个条目
   （5 仓库 + 10 节点缓存 + 2 元数据），节点 blob 同样硬链接、空节点目录保持为空。
6. **边界**：未知副本号 → 400；对副本提交新轮次 → 400；完成态/无活动轮次不能开副本 → 400。

## 7. 已实现行为清单

- [x] 本地目录模拟 1 个仓库 + 最多 4 节点，内容寻址 blob
- [x] 启动自动生成 5 个确定性样例层与 4 组可直接试传的请求体（`/api/v1/samples`）
- [x] 摘要/字节数/节点/方向/额度的结构与语义校验（422 与 400 区分）
- [x] 分来源发送额度（仓库与节点独立），转发同样扣来源额度
- [x] DFS 精确规划：方向约束、额度约束、链路黑名单、非目标节点中转
- [x] 真实文件传输（分块 64B、fsync、临时文件 + 原子改名 + 落盘 SHA-256 复核）
- [x] 无解不传文件并报告缺层；幂等：目标已持有的层不重复传输、不扣额度
- [x] 任意一笔传输可模拟发 N 字节后中断，半成品丢弃、已发字节照计
- [x] 重试保留已校验层、按剩余额度重新规划，尝试历史完整保留
- [x] 状态查询：备齐情况、逐层 present/缺失原因、各来源 cap/sent/remaining
- [x] 从中断轮次开独立试验副本：固定仓库/节点缓存/请求/实发字节/尝试记录五项现场
- [x] 副本两项创建预算（条目数、正文字节，含临时文件与元数据）与实际峰值；
      硬链接复用已有正文不新增正文，跨设备自动退回字节复制；超限/失败原子回滚不留副本
- [x] 状态/重试/清空接口带 `copy_id` 操作副本、省略操作原环境；两边各自清空/重试互不影响
- [x] 副本轮次落盘，重启后用原副本号续用，已成功的重试与清空仍生效
- [x] `/docs` Swagger 交互、`/health`、管理重置、docker compose、23 条 pytest 用例

## 8. 待补项 / 已知简化

- [ ] 传输在请求线程内同步执行，未做异步队列与并发传输；大文件场景需引入后台 worker
- [ ] 原环境状态仍只在内存（重启后原轮次清空，但盘上层文件保留）；试验副本已完整持久化，
      多实例共享仍需换数据库/分布式锁（当前仅进程内 `asyncio.Lock`）
- [ ] 未实现真实 Registry HTTP API（manifest、Bearer token、Range 续传），blob 仅本地文件模拟
- [ ] 中断是确定性模拟（按字节阈值），未模拟网络抖动、校验和错误、磁盘满等故障注入
- [ ] 规划器为通用 DFS，未做最小化总字节/最短完成时间等优化目标（当前优先最短传输数）
- [ ] 无鉴权与多租户隔离，`/api/v1/admin/reset` 与 `/api/v1/copies` 目前裸露，生产需加认证
- [ ] 节点数、层数量超过当前上限（4 节点 / 5 层）时需重新评估搜索复杂度
- [ ] 副本暂无删除接口与创建数量上限；长期运行需补充副本 GC 与配额管理
