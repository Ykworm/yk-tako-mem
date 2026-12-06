# yk-tako-mem

记忆独立产品 **tako-mem（简称 tm）**：对齐 mem0 自托管 REST 协议的记忆服务，外加一个模型配置模块。

方案与真源在 yk-tako 仓库的 [`doc/109-记忆独立产品与模型配置.md`](https://github.com/Ykworm/yk-tako/blob/main/doc/109-记忆独立产品与模型配置.md)。**本仓库只放代码**——设计理由、协议对照、验收口径都在那篇文档里，这里只讲「里面有什么、怎么用、怎么测」。

## 里面有什么

| 包 | 是什么 | 谁在用 |
|---|---|---|
| `memory/` | **记忆内核**。记忆的写入、抽取、召回、队列、文件同步、向量臂 | tako 在进程内直接链它；tm 服务链同一份 |
| `modelconfig/` | **模型配置模块**：三格（`agent`／`memory.extract`／`embedding`）× 三级（用户→组织→实例）的解析与存储 | 真源侧在 agent 平台，副本侧在 tm；两边是同一个包 |
| `calllog/` | **模型调用日志**：每次模型调用记一行（谁、哪一格、级别、密钥指纹、token、耗时、成败） | 宿主写、tm 读（控制台「模型调用」页） |

三个包互不 import，也**不 import `yk-tako-eino` 的任何包**（包边界由宿主仓库的 `scripts/check-package-boundaries.sh` 机器检查）。

### `memory/` 里有什么

- **数据面**：`memory_items`（真源，一条记忆一行）与 `recall_items`（召回投影）。写入走「行变化 + 批次标记 + 任务 done」同一笔事务。
- **抽取**：从一场对话抽出条目、筛相关候选、裁决成动作列表，一次事务写库（PG 两层 `pipeline` 模式）。
- **队列**：PostgreSQL 认领 + 租约 + 对账器（Redpanda 只负责「叫醒」）。四种故障语义写在 `memory_queue.go` 的注释里。
- **向量臂**（2026-12-06 新增）：检索时向量候选与词面候选取并集、按名次合并（RRF k=60）。向量按**索引空间**存——空间号 = `sha256(模型引用 + "\n" + 原始格地址)` 的前 16 位十六进制，一个空间一张表 `memory_vec_<空间号>`，建表同一步建 HNSW 余弦索引。换 embedding 模型 = 换空间号 + 跑补算任务，**老空间的向量还在，可以切回去**。
- **markdown 模式**：`USER.md` 与项目 `runtime/memory/MEMORY.md` 的同步直写（`pipeline` 是另一条路，两种模式二选一）。

### 已知缺口（第一包交卷时）

写在这里免得误以为已经完成：

- **向量任务永不收口**：`embed`／`reembed` 处理完后没有把 `status` 写成 `done`（`CompleteMemoryJob` 在生产代码里没有调用方），于是任务反复重跑、反复调 embedding 接口。
- **「前 50 名」实测只回 40 条**：pgvector 的 `hnsw.ef_search` 默认是 40，`Search` 没设它。
- **10% 可见档可能命中 0 条**：规划器选 HNSW 优先时，先取「全局最近」再过可见性（近似索引的过滤在索引扫描之后才应用）。
- **维度上限 2000**：向量列是 `vector(2000)`，更常见的 3072 维 embedding（`text-embedding-3-large` 那类）当前按 `121009` 拒收。`halfvec` 路径已实测可行（≤4000 维、单维相对误差 ≤0.05%、检索前 5 名不变），等用户拍板。
- 模型调用日志的**失败行**在 run 收尾时可能写不进去（落库用的是已取消的 ctx）。

细节与修法见 doc/109 第 9.3 与第 11.1 节。

## 与 yk-tako 的关系

yk-tako 以 **git 子仓库**引入本仓库，并在自己的 `go.mod` 里写两行：

```
require github.com/Ykworm/yk-tako-mem v0.0.0
replace github.com/Ykworm/yk-tako-mem => ./third_party/yk-tako-mem
```

克隆 yk-tako 之后：

```bash
git submodule update --init --recursive
```

`replace` 指向本地目录，所以改本仓库的代码在 yk-tako 里立刻生效，不用发版。

## 依赖

- Go 1.27
- PostgreSQL + **pgvector**（向量臂要 `vector` 扩展；`pg_search` 扩展的安装会顺带装上它）
- 记忆队列用 **Redpanda**（Kafka 协议），不走 Redis

## 测试

```bash
go test ./...
go vet ./...
```

单元测试**不打模型、不需要 API Key、不依赖 PG/Redis**（需要库的单测用 `memory/internal/testdb` 起临时实例）。

活体验收脚本在 yk-tako 仓库的 `scripts/acceptance/` 下（`memory_vector_live.sh`、`model_slots_live.sh`、`model_slot_custom_url_live.sh`、`memory_vector_bench.sh` 等），跑法见那个目录的 README。

## 状态

**第一包已落地**（模型配置真源 + 内核抽离 + PG 单库向量 + 模型调用日志），第二～四包（tm 独立服务与控制台、其余三种载体、LLM 网关）尚未施工。

本仓库是 **Ykworm/yk-tako-mem**，公开。GitHub 是主仓，AtomGit 是镜像。
