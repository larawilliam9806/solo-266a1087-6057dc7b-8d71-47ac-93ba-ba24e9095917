# EC Repair Scheduler

一个用 FastAPI 实现的本地对象存储纠删码（Erasure Coding）分片修复排程服务。它接收条带、节点容量、节点入/出带宽、节点间链路带宽以及已完成批次，生成可执行的分批修复计划，并支持批次成功/失败回报、安全重试、源分片复用和幂等资源账本。

## 核心保证

- 每个修复操作选取该条带当前可用的 `k` 个不同分片作为源（同一节点上的本地分片按零网络传输处理）。
- 生成批次时，只使用批次开始时已经存在的分片；同一批次内新写入的分片不会作为本批次源。
- 前一批成功写入并回报后，其分片进入源池，可被后续批次使用。
- 每批都校验：
  - 条带当时至少有 `k` 份可用分片；
  - 目标节点剩余容量；
  - 源节点出带宽；
  - 目标节点入带宽；
  - 有向链路带宽；
  - 可选的节点对共享带宽。
- 带宽限制按“一个批次调度窗口内可传输的量”理解。若带宽单位是 MB/s，可把 `default_shard_size`/`shard_size` 设为一个窗口内对应的数据量，或直接把带宽上限换算为窗口配额。
- 成功回报按 `operation_id` 幂等扣费，重复成功不会重复扣容量或重复添加分片。
- 失败回报释放当前执行租约；重复失败不会多次释放。重试只维护一个当前租约，重复点击重试不会叠加资源占用。
- 已成功写入的分片可登记为盘上丢失：分片移出可用源池，成功回报与容量账保留，重报成功也不会让该片重新可用。
- 丢失分片按原计划取源关系阻塞下游批次，计划详情给出从缺片到受阻批次的依赖链；受阻批次不能新领租约或无租约报成功，登记前已持租约的批次仍可结算。
- 无可行计划时返回 `blocking_stripe`、`reason` 和结构化 `blocker.details`。

## Docker Compose 启动

```bash
docker compose up --build
```

服务监听：

- API: <http://localhost:8000>
- Swagger UI: <http://localhost:8000/docs>
- 健康检查: <http://localhost:8000/healthz>

也可以本地运行：

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

## 主要接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/schedule` | 无状态规划，只返回计划或阻塞条带 |
| POST | `/api/v1/plans` | 创建可回报、可重试的有状态计划 |
| GET | `/api/v1/plans` | 列出计划摘要 |
| GET | `/api/v1/plans/{plan_id}` | 获取完整计划、节点状态、分片池和资源账本 |
| POST | `/api/v1/plans/{plan_id}/batches/{batch_id}/report` | 回报批次成功/失败 |
| POST | `/api/v1/plans/{plan_id}/batches/{batch_id}/retry` | 重试失败批次或获取当前运行租约 |
| POST | `/api/v1/plans/{plan_id}/lost-shards` | 登记已成功写入但在盘上丢失的分片 |
| GET | `/api/v1/plans/{plan_id}/lost-shards` | 查看丢失登记、受阻批次和依赖链 |
| POST | `/api/reports` | 在 body 中传 `plan_id`、`batch_id` 的扁平回报接口 |
| POST | `/api/retry` | 在 body 中传 `plan_id`、`batch_id` 的扁平重试接口 |
| POST | `/api/lost-shards` | 在 body 中传 `plan_id`、`operation_id` 的扁平丢失登记接口 |

同时提供 `/plan`、`/api/plan`、`/repair-plans`、`/api/repair/report` 等常见路径别名。

## 请求示例

仓库包含 `examples/repair_request.json`。最小示例：

```json
{
  "plan_id": "demo-1",
  "stripes": [
    {
      "stripe_id": "stripe-a",
      "k": 2,
      "existing_shards": ["n1", "n2", "n3"],
      "pending_shards": ["a-3", "a-4"]
    }
  ],
  "nodes": [
    {"node_id": "n1", "available_capacity": 20, "inbound_bandwidth": 100, "outbound_bandwidth": 100},
    {"node_id": "n2", "available_capacity": 20, "inbound_bandwidth": 100, "outbound_bandwidth": 100},
    {"node_id": "n3", "available_capacity": 20, "inbound_bandwidth": 100, "outbound_bandwidth": 100},
    {"node_id": "n4", "available_capacity": 20, "inbound_bandwidth": 4, "outbound_bandwidth": 100}
  ],
  "links": [
    {"source": "n1", "target": "n4", "bandwidth": 2},
    {"source": "n2", "target": "n4", "bandwidth": 2},
    {"source": "n3", "target": "n4", "bandwidth": 2}
  ],
  "completed_batches": []
}
```

生成计划：

```bash
curl -sS -X POST http://localhost:8000/api/v1/plans \
  -H 'Content-Type: application/json' \
  --data @examples/repair_request.json
```

无状态规划：

```bash
curl -sS -X POST http://localhost:8000/api/schedule \
  -H 'Content-Type: application/json' \
  --data @examples/repair_request.json
```

回报成功：

```bash
curl -sS -X POST \
  http://localhost:8000/api/v1/plans/demo-1/batches/batch-001/report \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1-batch-001-ok-1' \
  -d '{"status":"success"}'
```

回报失败、安全重试、再次成功：

```bash
curl -sS -X POST \
  http://localhost:8000/api/v1/plans/demo-1/batches/batch-001/report \
  -H 'Content-Type: application/json' \
  -d '{"status":"failed","error":"network timeout"}'

curl -sS -X POST \
  http://localhost:8000/api/v1/plans/demo-1/batches/batch-001/retry \
  -H 'Content-Type: application/json' \
  -d '{}'

curl -sS -X POST \
  http://localhost:8000/api/v1/plans/demo-1/batches/batch-001/report \
  -H 'Content-Type: application/json' \
  -d '{"status":"success"}'
```

## 响应中的关键字段

可行计划：

```json
{
  "feasible": true,
  "status": "ready",
  "plan_id": "demo-1",
  "batches": [
    {
      "batch_id": "batch-001",
      "sequence": 1,
      "status": "pending",
      "operations": [
        {
          "operation_id": "op-stripe-a-a-3",
          "stripe_id": "stripe-a",
          "shard_id": "a-3",
          "target_node": "n4",
          "size": 1,
          "k": 2,
          "sources": [
            {"shard_id": "a-0", "node_id": "n1", "transfer_amount": 1},
            {"shard_id": "a-1", "node_id": "n2", "transfer_amount": 1}
          ],
          "transfers": [
            {"source_node": "n1", "target_node": "n4", "amount": 1},
            {"source_node": "n2", "target_node": "n4", "amount": 1}
          ]
        }
      ],
      "resource_usage": {
        "node_inbound_bandwidth": {"n4": 2},
        "node_outbound_bandwidth": {"n1": 1, "n2": 1},
        "link_bandwidth": {"n1->n4": 1, "n2->n4": 1},
        "target_capacity": {"n4": 1}
      }
    }
  ],
  "blocking_stripe": null,
  "blocker": null
}
```

不可行时：

```json
{
  "feasible": false,
  "status": "infeasible",
  "blocking_stripe": "stripe-a",
  "reason": "INSUFFICIENT_SHARDS",
  "blocker": {
    "stripe_id": "stripe-a",
    "reason_code": "INSUFFICIENT_SHARDS",
    "reason": "INSUFFICIENT_SHARDS",
    "message": "...",
    "details": {"available_shards": 1, "k": 2}
  }
}
```

常见阻塞原因：

- `INSUFFICIENT_SHARDS`：当前可用分片少于 `k`。
- `UNKNOWN_TARGET_NODE`：指定目标节点未在节点资源中声明。
- `TARGET_CAPACITY_EXCEEDED` / `INSUFFICIENT_CAPACITY`：目标容量不足或无法完成容量摆放。
- `SOURCE_EGRESS_EXCEEDED`：源节点出带宽不足。
- `TARGET_INGRESS_EXCEEDED`：目标节点入带宽不足。
- `LINK_BANDWIDTH_EXCEEDED`：有向节点间链路超限。
- `PEER_BANDWIDTH_EXCEEDED`：节点对共享带宽超限。

## 已完成批次

`completed_batches` 支持完整批次对象：

```json
{
  "batch_id": "batch-001",
  "status": "success",
  "operations": [
    {
      "stripe_id": "stripe-a",
      "shard_id": "a-3",
      "target_node": "n5",
      "size": 1
    }
  ]
}
```

成功批次中的写入会加入源池。默认认为 `nodes[].available_capacity` 已经反映这些已完成写入，因此不会再次扣容量；如果传入的是初始容量并希望调度器代扣已完成批次，可设置：

```json
"deduct_completed_capacity": true
```

## 分片丢失登记与受阻批次

已经回报成功的修复分片也可能在盘上丢失。值班员可以凭**计划编号**和**写入操作编号**（`operation_id`）登记丢失：

```bash
curl -sS -X POST http://localhost:8000/api/v1/plans/demo-1/lost-shards \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: loss-demo-1-op-1' \
  -d '{"operation_id":"op-stripe-a-a-3","reason":"disk failure"}'
```

登记语义：

- 只有**已成功提交写入**的操作可以登记丢失；未提交的 `operation_id` 返回 `404 OPERATION_NOT_FOUND`。
- 丢失分片立即从可用源池（`shard_pool`）中移除，但**原始成功回报和容量账原样保留**：`capacity_charges`、节点已扣容量、`shard_writes` 记录都不变，只在写入记录上标注 `lost: true`。
- 登记是幂等的：重复登记同一操作返回 `duplicate: true`；之后即使重放该批次的成功回报，丢失分片也**不会重新进入源池**。
- 同一条带上其他已确认写入的分片仍然可以取源，不受影响。

### 受阻批次与依赖链

服务按**原计划记录的取源关系**（每个操作的 `sources`）重算哪些未完成批次因此受阻：

- 直接受阻：批次的计划源中包含丢失分片，`blocked_reason = LOST_SOURCE_SHARD`。
- 传递受阻：批次读取的分片由另一个受阻批次写入，缺口沿取源关系向下游传播，`blocked_reason = BLOCKED_UPSTREAM_BATCH`。
- 已成功的批次保持成功状态不变，但其写入若逻辑上依赖丢失分片，仍会把缺口传递给下游。

计划详情中，每个受阻批次带有 `dependency_chains`，顶层 `loss_dependency_chains` 汇总从缺片到受阻批次的完整链路，链路节点顺序为：丢失分片 → 中间批次 → 受阻批次。

受阻批次的执行规则：

- **不能新领执行租约**（`retry` 返回 `409 BATCH_BLOCKED_BY_LOST_SHARD`）。
- **不能未经启动直接报成功**（无活动租约的成功回报返回同样的 `409`）。
- 登记丢失前**已经持有租约**的批次仍可正常结算（成功或失败），其租约不会被登记操作撤销。
- 批次成功写入后会**重新判断下游是否受阻**；失败后的重试按**当前**受阻结果判断，受阻后无法再领新租约。
- 未受影响的批次可以按原顺序**跳过受阻项**继续，但运行中的批次必须先结算（返回 `BATCH_ALREADY_RUNNING`）。

查询丢失登记与依赖链：

```bash
curl -sS http://localhost:8000/api/v1/plans/demo-1/lost-shards
```

## 兼容的别名字段

服务支持常见命名差异，例如：

- 条带：`stripe_id|id|name`、`k|k_value|threshold`
- 现有分片：`existing_shards|available_shards|nodes|existing_nodes|alive_nodes`
- 待修复分片：`pending_shards|missing_shards|broken_shards|to_repair`
- 容量：`available_capacity|free_capacity|capacity|available_space`
- 入带宽：`inbound_bandwidth|ingress_bandwidth|max_inbound|write_bandwidth`
- 出带宽：`outbound_bandwidth|egress_bandwidth|max_outbound|read_bandwidth`
- 链路：`links|bandwidth_limits|bandwidth_matrix`，支持 `{source,target,bandwidth}`、`{nodes:[a,b],bandwidth}` 和 `{"a->b": 10}` 等形式。

## 测试

```bash
python -m pip install -r requirements.txt pytest httpx
python -m pytest
```

测试覆盖基础规划、`k` 源选择、容量阻塞、带宽拆批、已完成批次复用、计划内前批写入复用、成功回报幂等、失败后重试不重复占用资源，以及分片丢失登记、受阻依赖链、租约门控和跳过受阻项等场景。

## 设计说明

调度器先按提交的条带顺序做带回溯的“单批可行性搜索”：每个修复操作都可以暂时独占一个批次窗口，因此带宽会重置；搜索过程中把已修复分片加入源池，使后续操作可以使用新分片。找到容量、目标和源集合后，再进行贪心合批：如果下一个操作能与当前批次共享带宽窗口就合并，否则关闭当前批次并开启新批。这样既能生成资源利用率更高的批次，也不会把合批失败误判成全局不可行。

状态默认保存在进程内存中，适合本地、单机和 Docker Compose 演示。
