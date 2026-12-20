# Apache Iceberg 实战培训：从零基础到生产专家（GCP Lakehouse）

> 课程代码仓库：[data-lake-house](../../../README.md)
> 技术基线：Apache Iceberg 1.10.1 · Spark 4.0 · Dataproc Serverless runtime 2.3 · Lakehouse Runtime Catalog（原 BigLake Metastore）Iceberg REST Catalog · Google Cloud Storage
> 文档语言：简体中文 ｜ 英文版本：[en.md](en.md)

本课程是一套**单一进阶式、实验驱动**的 Apache Iceberg 培训教材，全部示例、命令、配置与代码走读都直接取自本仓库 `data-lake-house`。课程从"为什么需要表格式"讲起，逐层深入到元数据层级、表格式规范、Spark 读写工程、GCP 部署架构、性能调优、生产运维、安全治理，最后进入 REST Catalog 协议、提交冲突重试等专家专题，并在第 10 章提供 8 个可直接执行的综合实验。

---

## 课程说明

### 适用对象与前置知识

| 项 | 说明 |
| --- | --- |
| 适用对象 | 数据平台/数据工程/大数据开发/SRE，希望系统掌握 Iceberg 并能落地到 GCP Lakehouse 的工程师 |
| 前置知识 | 基础 SQL、Python 与 PySpark 阅读能力、了解 GCS 与 IAM 基本概念；不要求事先接触过 Iceberg |
| 实验环境 | 已按 [README.md](../../../README.md) 完成部署的开发环境：GCP 项目 Owner（或等价权限）、已登录 `gcloud`、可执行 `make` 目标 |
| 实验成本 | 实验会触发 Dataproc Serverless 与 Dataflow 计费；完成后可按第 10 章"清理"小节停用或销毁资源 |
| 建议学时 | L1–L2 约 4 小时，L3 约 6 小时，L4 约 4 小时，第 10 章实验约 3 小时（可按章节拆分） |

### 等级图例与学习路径

| 等级 | 含义 | 对应章节 |
| --- | --- | --- |
| L1 零基础 | 建立直觉：问题是什么、Iceberg 解决什么、核心概念有哪些 | 第 1–2 章 |
| L2 进阶 | 理解表格式规范与 Spark 读写语义，能独立编写与阅读读写代码 | 第 3–4 章 |
| L3 生产实战 | 会在 GCP 上部署、调优、运维、回填与排障 | 第 5–7 章 |
| L4 专家 | 掌握协议细节、并发机制、安全治理与多引擎取舍 | 第 8–9 章 |

```mermaid
flowchart LR
    L1["L1 零基础<br/>第 1-2 章"] --> L2["L2 进阶<br/>第 3-4 章"]
    L2 --> L3["L3 生产实战<br/>第 5-7 章"]
    L3 --> L4["L4 专家<br/>第 8-9 章"]
    L4 --> LAB["第 10 章<br/>综合实验 8 个"]
    LAB --> L4
```

### 课程地图

| 章节 | 主题 | 难度 | 核心产物 | 仓库关联文件 |
| --- | --- | --- | --- | --- |
| 第 1 章 | 为什么需要表格式：对象存储 + Parquet 的困境 | L1 | 问题清单、本仓库三条数据路径 | [README.md](../../../README.md)、[ingest.py](../../../pipelines/streaming/ingest.py) |
| 第 2 章 | 核心概念与元数据层级 | L1–L2 | 元数据 ER 图、读写时序图 | [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) |
| 第 3 章 | 表格式深入：v1/v2/v3、删除文件、隐藏分区 | L2 | 格式对比、裁剪链路 | [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) DDL |
| 第 4 章 | 查询与写入工程 | L2–L3 | MERGE 幂等设计、代码逐段走读 | [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py)、[iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) |
| 第 5 章 | GCP 部署架构 | L3 | 架构图、认证时序、成本模型 | [orchestration.tf](../../../infra/orchestration.tf)、[submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)、[iam.tf](../../../infra/iam.tf) |
| 第 6 章 | 性能调优 | L3 | 表健康巡检 SQL、压缩参数 | [iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) |
| 第 7 章 | 生产运维 | L3–L4 | Runbook、回填与容灾 | [operations.md](../../../docs/operations.md) |
| 第 8 章 | 安全与治理 | L4 | 最小权限矩阵、PII 删除模式 | [security.md](../../../docs/security.md)、[iam.tf](../../../infra/iam.tf) |
| 第 9 章 | 专家专题 | L4 | REST 协议、冲突重试、多引擎集成 | [orchestration.tf](../../../infra/orchestration.tf) |
| 第 10 章 | 综合实验（8 个） | 全级别 | 可复现实验步骤与预期输出 | 全部关键文件 |

### 实验环境变量约定

后文所有命令都假设已导出以下环境变量（与仓库 README 一致）：

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET=${PROJECT_ID}-lakehouse-${ENVIRONMENT}
export CATALOG_ID=lakehouse
```

---

## 第 1 章 为什么需要表格式：从对象存储到 Lakehouse

> 难度：L1 零基础 ｜ 实验：观察 bronze Parquet 与 Iceberg silver 的差异（对应第 10 章 Lab 2）

### 1.1 从数据仓库到 Lakehouse

数据平台的存储形态大致经历了三个阶段：

| 阶段 | 代表形态 | 存储 | 计算 | 事务/语义 | 主要痛点 |
| --- | --- | --- | --- | --- | --- |
| 数据仓库 | 传统 MPP / 数仓一体机 | 专有格式 | 与存储耦合 | 强 ACID | 成本高、格式封闭、扩展受限 |
| 数据湖 | HDFS / 对象存储 + Parquet/ORC | 开放文件格式 | 存算分离 | 无表级事务 | 并发写冲突、演化困难、易变"数据沼泽" |
| Lakehouse | 对象存储 + **开放表格式**（Iceberg/Hudi/Delta）+ 多引擎 | 开放文件格式 | 存算分离、多引擎 | 表级 ACID、快照隔离 | 需要维护元数据与文件布局 |

Lakehouse 的核心思想是：**数据依然以 Parquet 等开放列式文件存放在廉价对象存储上，但在文件之上增加一层"表格式"（Table Format）元数据**，把"哪些文件属于表的哪个版本"这一事实从"目录约定"变成"可事务提交的元数据"。

Apache Iceberg 正是这层表格式的开放标准之一，其官方文档对它的定位是：

- 面向海量分析数据集的开放表格式（Open Table Format）；
- 支持 Spark、Trino、PrestoDB、Flink、Hive、Impala 等多引擎读写；
- 面向"最终一致的对象存储"设计，解决对象存储上的正确性问题。

### 1.2 对象存储 + Parquet 的六个硬伤

对象存储（如 GCS）不是文件系统：对象**只能整体写入或整体替换**，不能原地追加或修改字节；`LIST` 操作既慢又不是快照一致的；多个写入者同时写同一个前缀时没有锁，也没有"提交"概念。数据湖早期直接把 Parquet 按 `dt=2026-12-20/part-xxx.parquet` 放入对象存储，会立刻遇到以下问题：

| # | 问题 | 在 GCS + Parquet 上的具体表现 | 仓库中的对照 |
| --- | --- | --- | --- |
| 1 | **无 ACID / 部分可见** | 作业写了一半失败，已写入的 `part-*` 文件留在目录中，读者读到半成品；没有回滚 | bronze 区只做"仅追加"的原始沉淀，不直接对 BI 提供最终语义 |
| 2 | **无版本/无时间旅行** | 文件被覆盖后旧内容丢失，无法回答"昨天 12:00 表里是什么"；误删难恢复 | Iceberg silver 用快照支持 `VERSION AS OF` 与回滚 |
| 3 | **并发写无协调** | 两个作业同时写同一分区互相覆盖，或靠对象覆盖随机决定"最后写者" | 流式写 bronze、批处理只写 Iceberg，避免双写同一张表 |
| 4 | **Schema 演化困难** | 加列需要全量重写历史文件才能保证一致；改名/删列会让旧数据错位 | Iceberg 元数据级 Schema 演化，不重写数据文件 |
| 5 | **分区演化困难** | 从按天分区改为按小时，需要把历史数据搬家重写；查询还必须知道分区目录写法 | Iceberg 隐藏分区 + 多 `spec_id` 共存 |
| 6 | **规划与小文件瓶颈** | 分区多时 `LIST` 成千上万个对象极慢；大量小文件导致每个查询都要逐一打开 | 每周 `rewrite_data_files` 合并小文件 |

```mermaid
mindmap
  root((GCS 上的 Parquet))
    无事务
      作业失败留下半成品
      读者看到部分数据
    无时间旅行
      覆盖后旧数据丢失
      误删难以回退
    并发写
      多作业互相覆盖
      无提交冲突检测
    演化困难
      Schema 变更要重写历史
      分区变更要搬家
    查询规划瓶颈
      分区多导致 LIST 慢
      小文件拖垮扫描
```

**结论**：对象存储非常适合做"廉价的不可变大对象"存储，但缺少"表"的抽象。我们需要一层元数据，把"表在某个时间点的完整文件集合"记录下来，并能原子地更新这个集合——这就是表格式（Table Format）。

### 1.3 Iceberg 的定位与核心承诺

Iceberg 不替代 Parquet，也不替代计算引擎。它定义了一套**表元数据规范**，回答四个问题：

1. **这张表当前由哪些文件组成？** —— `metadata.json` → manifest list → manifest → data/delete files。
2. **表结构（Schema）和分区布局是什么？** —— 编号化的 schema、partition spec、sort order，随元数据演进。
3. **表的每个历史版本是什么？** —— snapshot（快照）构成一棵树，支持时间旅行与回滚。
4. **多个写入者如何并发且正确地提交？** —— 乐观并发 + 原子替换元数据指针 + 冲突重试。

| 原始问题 | Iceberg 的对应机制 | 详解章节 |
| --- | --- | --- |
| 无 ACID | 一次提交生成新 `metadata.json` 并原子替换 catalog 指针；读者永远看到完整快照 | 第 2、3 章 |
| 无并发控制 | 乐观并发：先写文件，再提交元数据；目录（Catalog）校验冲突并重试 | 第 3、9 章 |
| Schema 演化 | 列用 field id 标识，增删改列只改元数据 | 第 2、3、4 章 |
| 分区演化 | 分区用 `partition spec`（含 `spec_id`）描述，旧文件继续按旧 spec 读取 | 第 2、3 章 |
| 无时间旅行 | 快照保留 + `VERSION AS OF` / `TIMESTAMP AS OF` + 回滚存储过程 | 第 4、7 章 |
| 查询规划慢 | manifest list 分区摘要、manifest 分区统计、文件列级 min/max 三级裁剪 | 第 3、6、9 章 |
| 小文件多 | `rewrite_data_files` 合并、`expire_snapshots` 清理 | 第 4、6 章 |
| 行级更新/删除 | v2 的 delete files（position/equality delete），或 Copy-on-Write 重写 | 第 3 章 |

### 1.4 Iceberg 在本仓库中的位置

本仓库是"低成本、实时可查"的混合架构 Lakehouse，Iceberg 承担 **silver 层（清洗后的明细层）**，是整个数据的可信事实源之一（另一个事实源是 GCS 上的 bronze 原始 Parquet，ClickHouse 是可重建的派生服务层）。架构中有三条路径：

- **热路径（秒级）**：Pub/Sub → Dataflow（`pipelines/streaming/ingest.py`）→ 同时写 GCS bronze（60 秒窗口、Zstd Parquet）与 ClickHouse（4 秒窗口批量插入）。
- **批路径（每日 UTC 02:15）**：Cloud Scheduler → Cloud Workflows → Dataproc Serverless 运行 `pipelines/batch/bronze_to_iceberg.py`，读取最近 `--lookback-hours`（默认 24）小时内修改过的 bronze Parquet，批内按 `event_id` 去重后 `MERGE INTO` Iceberg 表 `lakehouse.silver.events`。
- **维护路径（每周日 UTC 03:00）**：同一个工作流运行 `pipelines/batch/iceberg_maintenance.py`，执行 `rewrite_data_files`（合并小文件）与 `expire_snapshots`（过期快照）。

```mermaid
flowchart LR
    subgraph HOT["热路径 秒级"]
        PS["Pub/Sub events-raw"] --> DF["Dataflow ingest.py"]
        DF -->|"60s 窗口 Zstd Parquet"| BRONZE[("gs://bucket/bronze/events/")]
        DF -->|"4s 窗口批量插入"| CH[("ClickHouse lakehouse.events")]
    end
    subgraph BATCH["批路径 每日 UTC 02:15"]
        SCH1["Cloud Scheduler"] --> WF1["Cloud Workflows"]
        WF1 --> J1["Dataproc Serverless<br/>bronze_to_iceberg.py"]
        J1 -->|"MERGE INTO"| SILVER[("Iceberg 表<br/>lakehouse.silver.events")]
    end
    BRONZE -->|"lookback 24h 按文件修改时间"| J1
    subgraph MAINT["维护路径 每周日 UTC 03:00"]
        SCH2["Cloud Scheduler"] --> WF2["Cloud Workflows"]
        WF2 --> J2["Dataproc Serverless<br/>iceberg_maintenance.py"]
        J2 -->|"rewrite_data_files / expire_snapshots"| SILVER
    end
    SILVER --- CAT["Lakehouse REST Catalog"]
    SILVER --- WH[("gs://bucket/lakehouse/")]
```

**设计要点（先记住，后文反复出现）**：

1. 流式链路**不直接写 Iceberg**，而是写不可变的 bronze Parquet，由批处理以幂等 `MERGE` 合并进 Iceberg。这让"秒级写入"与"Iceberg 提交冲突"解耦，也让回放/重算有原始数据兜底。
2. 表 `lakehouse.silver.events` 使用 `format-version=2`、按 `days(ts)` 分区、Zstd Parquet。
3. 批处理每次回看 24 小时，**重叠窗口是刻意设计的**：靠"批内去重 + 跨批 `MERGE INTO` 幂等 + `source.ts >= target.ts` 防回退"保证重跑和迟到数据都安全。

### 1.5 本章实验（精简版，完整版见 Lab 2）

目标：亲眼看到 bronze 是"目录里的 Parquet 文件"，而 silver 是"有版本、有 Schema、可 SQL 查询的表"。

```bash
# 1) 发布一条测试事件（Dataflow 作业需已通过 make stream-deploy 启动）
make smoke

# 2) 等待至少 60 秒窗口刷出 bronze 文件后，观察 bronze 目录
gcloud storage ls "gs://${BUCKET}/bronze/events/" | head

# 3) 触发一次 bronze → silver 批处理
make batch-run

# 4) 查看工作流执行与 Dataproc batch 状态
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=3
gcloud dataproc batches list --region="$REGION" --limit=5
```

**预期观察**：

- `gs://<bucket>/bronze/events/` 下出现 `.parquet` 文件，文件是"不可变的原始事实"，没有任何表结构登记；
- `make batch-run` 触发的 Dataproc driver 日志中会打印 `[bronze-to-iceberg] lookback files: N` 与 `[bronze-to-iceberg] merged into lakehouse.silver.events, total rows: M`；
- 在 Iceberg 中，这张表的每次写入都会产生一个新的 snapshot，能看到版本历史（第 10 章 Lab 3 会写脚本查询）。

### 本章小结与自测题

**小结**：对象存储 + Parquet 缺少表级事务、演化与规划能力；Iceberg 以"元数据驱动"的开放表格式补齐这些能力。本仓库用 bronze（流式追加）+ Iceberg silver（批处理幂等 MERGE）+ 每周维护（合并小文件、过期快照）的组合落地 Lakehouse。

1. 为什么说 GCS 上的 Parquet 目录"不是一张表"？请至少列出三个原因。
2. 本仓库为什么让 Dataflow 写 bronze Parquet，而不是直接流式写 Iceberg？
3. `days(ts)` 分区与"隐藏分区"分别解决了 1.2 节中的哪些问题？
4. 如果把批处理 lookback 从 24 小时改成 1 小时，会有什么收益和风险？

---

## 第 2 章 核心概念与元数据层级

> 难度：L1–L2 ｜ 实验：用 PySpark 元数据表巡检 Iceberg（对应第 10 章 Lab 3）

### 2.1 一张名词地图

| 术语 | 含义 | 在本仓库中的实例 |
| --- | --- | --- |
| **Catalog（目录）** | 表名到"当前元数据位置"的映射服务，负责命名空间、建表、提交协调与权限 | `lakehouse`（REST Catalog，BigLake/Lakehouse API） |
| **Namespace（命名空间）** | 表的分组（类似数据库/schema） | `silver`（由脚本 `CREATE NAMESPACE IF NOT EXISTS lakehouse.silver` 创建） |
| **Table（表）** | 全限定名 `catalog.namespace.table` | `lakehouse.silver.events` |
| **metadata.json** | 表元数据文件：schema、partition spec、sort order、快照列表、当前快照指针等 | `gs://<bucket>/lakehouse/.../metadata/0000x-<uuid>.metadata.json` |
| **Snapshot（快照）** | 表在某个提交时刻的完整状态，包含 snapshot-id、parent、sequence-number、manifest-list 路径、summary | 每次 `MERGE INTO` / `rewrite_data_files` 生成一个 |
| **Manifest list** | Avro 文件，列出该快照引用的所有 manifest 文件及其分区摘要 | `snap-<snapshot-id>-1-<uuid>.avro` |
| **Manifest file** | Avro 文件，逐条记录数据文件/删除文件的路径、分区、大小、列统计、状态 | 形如 `<uuid>-m0.avro` |
| **Data file** | 实际存数据的列式文件 | Parquet（Zstd 压缩） |
| **Delete file** | 记录"哪些行被删除"的文件（v2 的 position delete / equality delete；v3 的 deletion vector） | 仅 Merge-on-Read 写入模式产生；本表默认 Copy-on-Write |
| **Sequence number** | v2 起每次成功提交分配递增序号，用于决定 delete file 作用于哪些数据文件 | 快照与 manifest 条目上都有 |
| **Schema** | 列名、类型、field id、是否必填的集合，可多版本共存 | 脚本建表定义 5 个 `STRING`/`TIMESTAMP` 列，全部 `NOT NULL` |
| **Partition spec** | 分区字段 = 源列 + 变换（如 `days(ts)`），带 `spec_id` | `PARTITIONED BY (days(ts))` |
| **Sort order** | 文件内/分区内的排序约定，用于提升 min/max 裁剪效果 | 本仓库未显式设置，默认无序 |

> 路径说明：catalog 创建时指定默认位置 `--default-location gs://<bucket>/lakehouse`，具体表目录名与文件名由 catalog 与 Iceberg 客户端生成，上表中的路径形态是 Iceberg 的通用命名规则，实际以 `metadata_log_entries` 元数据表查到的位置为准。

### 2.2 元数据层级全景

Iceberg 的元数据是**分层索引**结构：顶层 `metadata.json` 很小，向下逐层展开，读取时尽量只打开必要的一层。

```mermaid
erDiagram
    METADATA_JSON ||--o{ SNAPSHOT : "snapshots"
    METADATA_JSON ||--o{ SCHEMA : "schemas"
    METADATA_JSON ||--o{ PARTITION_SPEC : "partition-specs"
    METADATA_JSON ||--o{ SORT_ORDER : "sort-orders"
    SNAPSHOT ||--|| MANIFEST_LIST : "manifest-list"
    MANIFEST_LIST ||--o{ MANIFEST_FILE : "manifest files"
    MANIFEST_FILE ||--o{ DATA_FILE : "content=0 entries"
    MANIFEST_FILE ||--o{ DELETE_FILE : "content=1 entries"

    METADATA_JSON {
        int format_version "本仓库为 2"
        string table_uuid
        string location "表根目录"
        int current_schema_id
        int default_spec_id
        long last_sequence_number
        long current_snapshot_id
    }
    SNAPSHOT {
        long snapshot_id
        long parent_snapshot_id
        int sequence_number
        string manifest_list
        string operation "append / overwrite / delete"
    }
    MANIFEST_FILE {
        int content "0=data 1=deletes"
        string path
        int partition_spec_id
        long sequence_number
        long min_sequence_number
    }
    DATA_FILE {
        int content "0=data 1=pos-delete 2=eq-delete"
        string file_path
        string file_format "PARQUET"
        long record_count
        long file_size_in_bytes
        map lower_bounds
        map upper_bounds
        long[] split_offsets
    }
```

一次读取涉及的指针链可以概括为：

```mermaid
flowchart TD
    M["metadata.json<br/>当前快照指针 + 历史快照列表"] --> S["Snapshot<br/>snapshot-id / sequence-number"]
    S --> ML["Manifest list<br/>每个 manifest 的分区摘要"]
    ML -->|"先按分区摘要裁剪"| MF1["Manifest A<br/>内容为数据文件元数据"]
    ML --> MF2["Manifest B<br/>内容为数据文件/删除文件元数据"]
    MF1 --> D1["Data files<br/>Parquet 对象"]
    MF2 --> D2["Data files + Delete files"]
```

### 2.3 读流程：从 SQL 到文件扫描

```mermaid
sequenceDiagram
    autonumber
    participant U as Spark 驱动与规划器
    participant C as REST Catalog
    participant G as GCS 元数据对象
    participant E as Spark Executors
    U->>C: GET /v1/config 与 loadTable(silver.events)
    C-->>U: metadata.json 位置、表元数据、表配置
    U->>G: 读取 metadata.json
    U->>G: 读取当前快照的 manifest list
    U->>G: 仅读取分区摘要命中的 manifest 文件
    U->>E: 下发 FileScanTask（命中的数据文件与删除文件）
    E->>G: 并行读取 Parquet 数据文件
    E-->>U: 按快照隔离返回结果行
```

要点：

- **规划在 driver/规划器完成**，只读取元数据（Avro/JSON），不解压数据文件；
- 若查询只需少部分分区，规划阶段就会把绝大多数 manifest 和数据文件裁掉（详见第 3.7 节）；
- 读取使用开始规划时确定的快照，即使期间有新的 `MERGE` 提交，本次查询结果依然一致（快照隔离）。

### 2.4 写流程：先写文件，再提交元数据

```mermaid
sequenceDiagram
    autonumber
    participant S as Spark 写入作业
    participant G as GCS 数据对象
    participant C as REST Catalog
    S->>G: 写新的 Parquet 数据文件（未被任何快照引用）
    S->>C: POST tables/silver/events（requirements + updates）
    C->>C: 校验 requirements 是否仍与当前元数据一致
    alt 校验通过
        C->>G: 写入新的 metadata.json 与 manifest 文件
        C-->>S: 200 返回新的表元数据
    else 校验失败
        C-->>S: 409 Conflict
        S->>C: 重新 loadTable 并在最新元数据上重放变更
    end
```

注意"新写入的数据文件在提交前对读者不可见"：只有 catalog 接受了新元数据，新快照才成为当前快照。失败作业留下的孤立文件不破坏表，但会占用存储，需要 `remove_orphan_files` 一类工具清理（见第 6、9 章）。

### 2.5 Snapshot、Sequence Number 与快照隔离

- **Snapshot**：每次提交（`MERGE INTO`、`INSERT`、`rewrite_data_files`、`expire_snapshots` 本身不产生数据快照但会改元数据）都会创建一个快照，包含 `snapshot-id`、`parent-snapshot-id`、`sequence-number`（v2）、`manifest-list`、`summary` 等。
- **Sequence number**：v2 起，每次成功提交获得严格递增的序号；manifest、数据文件、删除文件继承其所属快照的序号。它决定"删除文件对哪些数据文件生效"（见第 3.2、9.3 节）。提交重试时序号会重新分配。
- **快照隔离**：读者始终针对某个快照规划并读取，永远不会看到未提交或部分提交的数据；写入者之间通过乐观并发协调（第 3.6 节）。
- **历史与回滚**：快照通过 `parent-snapshot-id` 形成链；`expire_snapshots` 会删除不再被任何引用（当前快照、分支、标签）需要的旧快照及其独占文件。

```mermaid
stateDiagram-v2
    [*] --> S1 : 首次 MERGE 创建表
    S1 --> S2 : 次日 MERGE
    S2 --> S3 : rewrite_data_files 压缩
    S3 --> S4 : 再次 MERGE
    S4 --> S3 : rollback_to_snapshot 回到 S3
    S1 --> [*] : expire_snapshots 清理不可达快照
```

### 2.6 Schema 与 Partition Spec 的演化

| 演化操作 | 示例 | 是否只改元数据 | 说明 |
| --- | --- | --- | --- |
| 加列 | `ADD COLUMN device STRING` | 是 | 旧文件缺该列，读取时按 field id 解析为 `NULL` |
| 删列 | `DROP COLUMN source` | 是 | 列从 schema 移除，历史文件中的物理列仍在，只是不再映射 |
| 改名 | `RENAME COLUMN source TO src` | 是 | 依赖 field id 追踪列，不依赖列名，历史数据不会错位 |
| 类型放宽 | `INT` → `BIGINT`、`FLOAT` → `DOUBLE`、`decimal` 精度提升 | 是 | Iceberg 只允许安全的类型放宽（promotion） |
| 加分区字段 | 新 spec 增加或改为 `hours(ts)` | 是 | 新写入使用新 spec；旧文件保留旧 `spec_id`，读取时按各自 spec 解释 |
| 删除/替换分区字段 | 从 `days(ts)` 改为 `days(ts), bucket(16, event_id)` | 是 | 会产生新的 spec_id，不会重写历史文件 |

**为什么元数据级演化可行？** 因为 Iceberg 用 **field id** 而非列名/列位置来标识列，每个 manifest 和数据文件元数据记录 schema id 与字段统计。新增列没有历史统计，读取旧文件时该列自然为 `NULL`。

当新旧多个 partition spec 同时存在时，查询规划器会按每个 `spec_id` 分别把过滤条件投影成分区谓词：

```mermaid
flowchart TD
    Q["SELECT ... WHERE ts >= '2026-12-01 00:00:00'"] --> P["规划器按 spec_id 分组投影分区谓词"]
    P --> S0["spec 0: days(ts)"]
    P --> S1["spec 1: hours(ts)"]
    S0 --> F0["只保留 day 分区与条件相交的 manifest"]
    S1 --> F1["只保留 hour 分区与条件相交的 manifest"]
    F0 --> R["合并全部 FileScanTask"]
    F1 --> R
```

### 2.7 本章实验（精简版，完整版见 Lab 3）

目标：不写任何 Java/底层 API，只通过 Spark SQL 的**元数据表**观察第 2 章的全部概念。元数据表通过在表名后追加后缀访问，例如 `lakehouse.silver.events.snapshots`、`.files`、`.manifests`、`.entries`、`.partitions`、`.history`、`.metadata_log_entries`。

```bash
# 直接用第 10 章 Lab 3 的辅助脚本提交到 Dataproc Serverless（脚本与完整参数见 Lab 3）
gcloud dataproc batches submit pyspark "gs://${BUCKET}/temp/lab/run_sql.py" \
  --region="$REGION" --version=2.3 \
  --service-account="lakehouse-batch@${PROJECT_ID}.iam.gserviceaccount.com" \
  --properties="spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1,spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog,spark.sql.catalog.lakehouse.type=rest,spark.sql.catalog.lakehouse.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog,spark.sql.catalog.lakehouse.warehouse=bl://projects/${PROJECT_ID}/catalogs/lakehouse,spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO,spark.sql.catalog.lakehouse.header.x-goog-user-project=${PROJECT_ID},spark.sql.defaultCatalog=lakehouse" \
  -- \
  --catalog="$CATALOG_ID" \
  --warehouse="bl://projects/${PROJECT_ID}/catalogs/${CATALOG_ID}" \
  --project="$PROJECT_ID" \
  --sql="SELECT snapshot_id, parent_id, operation, committed_at FROM lakehouse.silver.events.snapshots ORDER BY committed_at"
```

**预期观察**：输出中每个 `MERGE` 对应一个快照，`operation` 为 `overwrite`（MERGE 在 Iceberg 中归类为 overwrite 操作），`parent_id` 串成一条链；在 `.files` 中能看到 `content=0` 的数据文件、分区值与 `record_count`；在 `.metadata_log_entries` 中能看到每次提交对应的 `metadata.json` 文件。

### 本章小结与自测题

**小结**：Catalog 管理"表名 → 当前元数据"的映射；`metadata.json` 向下索引快照、manifest list、manifest 与数据/删除文件；读流程先裁剪元数据再扫数据，写流程先写数据文件再提交元数据；快照提供隔离与时间旅行，field id 与 spec_id 支撑元数据级演化。

1. 一个快照的完整读取链路会依次打开哪些文件？哪一层可以做分区裁剪？
2. 为什么 `metadata.json` 不做成单个大文件、而是拆成 manifest list 与 manifest？
3. 表新增一个可空列后，为什么不需要重写历史 Parquet 文件？如果新增的是 `NOT NULL` 列呢？
4. 同一张表同时存在 `spec 0: days(ts)` 和 `spec 1: hours(ts)`，查询 `ts >= '2026-12-01'` 时规划器如何处理？

---

## 第 3 章 Iceberg 表格式深入

> 难度：L2 进阶 ｜ 实验：观察文件统计与删除文件（对应第 10 章 Lab 3 / Lab 6）

### 3.1 格式版本：v1 / v2 / v3（及 v4 方向）

| 版本 | 关键能力 | 行级删除 | 备注 |
| --- | --- | --- | --- |
| **v1** | 分析表基础能力：快照、Schema 演化、分区演化、隐藏分区 | 不支持 | 仅追加与整分区覆盖 |
| **v2** | 行级删除（position delete / equality delete 文件）、sequence number、删除文件进入 manifest | 是 | **本仓库 `format-version = '2'`**，也是当前大多数引擎（含 BigQuery Iceberg 外部表）支持的主流版本 |
| **v3** | 新类型：纳秒时间戳（带/不带时区）、`unknown`、`variant`、`geometry`、`geography`；列默认值；多参数分区/排序变换；行血缘（row lineage）；二进制 deletion vector；表加密密钥 | 是（deletion vector 更紧凑） | 规范已发布，引擎与 catalog 支持度需逐项验证后再启用 |
| **v4**（规范草案方向） | 元数据支持相对路径；不再允许写入 equality delete | 是 | 仅作技术趋势了解，不用于生产 |

实践建议：

- 本仓库固定 `format-version=2`。**格式版本只能升级、不能降级**，升级前必须确认 Spark 运行时、catalog（BigLake/Lakehouse REST Catalog）、以及所有读取引擎都支持目标版本。
- 表格式版本与引擎版本是两件事：升级 Iceberg jar 不会自动升级表的 `format-version`，需要 `ALTER TABLE ... SET TBLPROPERTIES ('format-version'='3')` 一类显式操作。

### 3.2 Position Delete 与 Equality Delete

v2 用删除文件表达行级删除：

| 维度 | Position delete | Equality delete |
| --- | --- | --- |
| 记录内容 | 数据文件路径 + 行在文件中的位置（pos） | 一组 equality 列的值（如 `event_id = 'e-1'`） |
| 写入方 | Spark/Trino/Presto/Flink 的 Merge-on-Read 更新/删除通常会生成 position delete | 流式 upsert 引擎（如 Flink）常生成 equality delete |
| 读取成本 | 低：按位置直接跳过行 | 高：需要把 equality 列读进来做匹配 |
| 存储成本 | 与删除行数成正比 | 与删除的键数成正比 |
| 作用范围判定 | 删除文件的 sequence number **大于等于**数据文件的 sequence number 时生效（可以删除同一提交写入的行） | 删除文件的 sequence number **严格大于**数据文件的 sequence number 时生效（不会误删同一提交新插入的行） |
| 仓库现状 | 本表默认 Copy-on-Write，`MERGE` 直接重写数据文件，不产生 delete 文件 | 不使用 |

删除文件同样按分区跟踪，并且带有自己的列统计，规划器可以据此跳过不相关的数据文件。

```mermaid
flowchart TD
    A["读取数据文件 data.parquet（data sequence number = 5）"] --> B{"当前快照的同一分区中是否有覆盖它的 delete 文件？"}
    B -->|"没有"| C["直接输出所有行"]
    B -->|"有 position delete（seq = 7）"| D["删除 data.parquet 中位置匹配的行"]
    B -->|"有 equality delete（seq = 7）"| E["按 equality 字段值匹配并删除对应行"]
    D --> F["输出剩余行"]
    E --> F
```

### 3.3 Copy-on-Write 与 Merge-on-Read

| 维度 | Copy-on-Write（COW） | Merge-on-Read（MOR） |
| --- | --- | --- |
| 写放大 | 高：重写受影响的数据文件 | 低：只追加 delete 文件（或小数据文件） |
| 读放大 | 低：读到即最新数据 | 高：读取时合并数据文件与 delete 文件 |
| 适用场景 | 批处理更新、读多写少、更新批量较大 | 高频小批量更新/删除、流式 upsert |
| 维护需求 | 较低 | 必须定期压缩以合并 delete 文件并重写数据文件 |
| Spark 配置 | `write.delete.mode` / `write.update.mode` / `write.merge.mode` 默认 `copy-on-write` | 显式设为 `merge-on-read` |

```mermaid
flowchart LR
    subgraph COW["Copy-on-Write"]
        C1["UPDATE / DELETE / MERGE"] --> C2["重写受影响的数据文件"] --> C3["新快照引用新文件，旧文件退出"]
    end
    subgraph MOR["Merge-on-Read"]
        M1["UPDATE / DELETE / MERGE"] --> M2["追加 delete 文件（或小数据文件）"]
        M2 --> M3["读取时合并 delete 文件"]
        M3 --> M4["定期 rewrite_data_files 物化删除"]
    end
```

**本仓库选择**：`silver.events` 保持默认 COW，每日批处理按 24 小时窗口批量 `MERGE`，读端（BI/下游）只面对干净的数据文件，不需要在查询时合并 delete 文件。如果未来把更新频率提高到分钟级，应评估 MOR + 更频繁的压缩，而不是无限制提高批处理频率。

### 3.4 隐藏分区与分区变换

传统 Hive 分区把分区列直接暴露为目录，查询必须写 `WHERE dt = '2026-12-20'` 才能裁剪；如果用户写成 `WHERE ts >= ...`，引擎无法裁剪，导致全表扫描，甚至因分区值与数据不一致导致结果错误。

Iceberg 的**隐藏分区（Hidden Partitioning）**把分区定义为"源列 + 变换（transform）"，分区值由写入引擎自动计算，用户只需对源列写过滤条件：

| Transform | 输入类型 | 输出 | 示例 |
| --- | --- | --- | --- |
| `identity` | 任意 | 原值 | `event_type` |
| `bucket[N]` | int/long/date/time/timestamp/string/... | 0..N-1 的哈希桶 | `bucket(16, event_id)` |
| `truncate[W]` | int/long/string/decimal | 截断到 W 宽度 | `truncate(8, event_id)` |
| `year` / `month` / `day` | date/timestamp | 年 / 月 / 日序号 | `day(ts)` |
| `hour` | timestamp | 小时序号 | `hour(ts)` |
| `void` | 任意 | 总是 `null`（用于废弃字段） | 旧 spec 中移除分区字段时使用 |

仓库中的 `PARTITIONED BY (days(ts))` 中，`ts` 是 `TIMESTAMP` 列，`days` 是 Iceberg 的日级变换，产出"自 Unix 纪元起的天数"。因此：

- 查询写 `WHERE ts >= current_timestamp() - INTERVAL 1 DAY` 就能自动投影到分区过滤，无需知道分区列；
- 对 `timestamptz` 而言，日/小时变换按 UTC 切分；批处理作业运行在 UTC 环境即可与仓库的 `Etc/UTC` 调度和数据契约一致，建议在提交属性中显式固定 `spark.sql.session.timeZone=UTC` 以免依赖运行环境默认时区。

### 3.5 排序规则（Sort Order）

Sort order 描述数据写入文件时的排序方式，元数据中维护多个 sort order 版本及默认 sort order id。作用：

- 让同一文件内的 min/max 统计更紧凑，提升文件内数据跳过效果（结合 Parquet row group 统计）；
- 让 `rewrite_data_files(strategy='sort')` 产出按指定列排序的大文件；
- 本仓库建表 DDL 未设置排序，表默认无序；如果 `event_type` 或 `ts` 的等值/范围过滤很多，可在维护任务中尝试 `sort` 策略并对比读取量。

### 3.6 快照隔离、乐观并发与冲突检测

Iceberg 采用**乐观并发（Optimistic Concurrency）**：

1. 写入者先独立写出数据文件（不修改任何共享元数据）；
2. 提交时向 catalog 发送"基于哪个基准快照/元数据 + 要做的元数据变更（updates）+ 校验条件（requirements）"；
3. catalog 校验 requirements（例如"当前快照仍是我基于的那个快照""当前 schema id 未变"）：
   - 全部成立：应用 updates，写入新 `metadata.json`，提交成功；
   - 任一不成立：拒绝提交（客户端视为冲突），写入者刷新元数据后重放变更并重试（可重试次数受 `commit.retry.num-retries` 等参数控制，默认 4 次）。

冲突规则（典型）：

| 并发组合 | 结果 |
| --- | --- |
| 两个作业各自 `append` 不同文件 | 兼容：后提交者基于最新元数据重放后成功，两个快照结果都保留 |
| 两个作业修改同一分区（如 `MERGE` 或 `rewrite`） | 取决于 updates 与 requirements：`rewrite` 删除旧文件时若旧文件已被他人删除/替换，会冲突并重试或失败 |
| 修改 schema 与其他写入并发 | 通常可重放；校验 field id、schema id 的一致性 |
| 长期运行作业在提交前发现基准快照已被 `expire_snapshots` 清理 | 提交失败，需要重跑（因此过期策略要长于最长作业时长） |

**与本仓库的关系**：每日批处理（02:15 开始）与每周维护（周日 03:00 开始）在时间上可能重叠。`MERGE` 与 `rewrite_data_files` 都可能在冲突后重试，维护脚本还开启了 `partial-progress.enabled`，把压缩结果分批提交，既减少单次提交冲突窗口，也避免长任务失败后全部白做（详见第 4.8、6.2、9.2 节）。

### 3.7 规划可扩展性：三级裁剪

扫描规划的目标是：**在不打开数据文件的前提下，尽可能少地产生 `FileScanTask`**。Iceberg 用三级统计：

| 层级 | 携带的统计信息 | 裁剪效果 |
| --- | --- | --- |
| Manifest list | 每个 manifest 的分区摘要：各分区字段的 `lower_bound`、`upper_bound`、`contains_null`、`contains_nan` | 跳过整个 manifest |
| Manifest file | 每个数据文件的分区值（partition tuple）、记录数、文件大小 | 跳过分区不匹配的文件 |
| 文件列统计 | 每个列的 `lower_bounds`、`upper_bounds`、`null_value_counts`、`value_counts`、`nan_value_counts` | 跳过列值范围不匹配的文件；在 Parquet 内部进一步按 row group 跳过 |

列统计的详细程度由表属性控制：`write.metadata.metrics.default`（默认 `truncate(16)`，字符串截断到前 16 个字符以控制元数据体积）、可对单列设置 `write.metadata.metrics.column.<col>` 为 `none` / `counts` / `truncate(N)` / `full`。指标越精确，裁剪越强，但 manifest 越大；可在 `.files` 元数据表的 `readable_metrics` 列中直接看到每列的统计。

```mermaid
flowchart TD
    A["查询: WHERE event_type = 'page_view' AND ts >= '2026-12-01'"] --> B["按 days(ts) 计算分区谓词: day >= 2026-12-01"]
    B --> C["读取 manifest list"]
    C --> D{"manifest 的分区摘要与谓词相交？"}
    D -->|"否"| X["跳过整个 manifest"]
    D -->|"是"| E["读取 manifest 文件"]
    E --> F{"文件的 partition 值匹配？"}
    F -->|"否"| Y["跳过该文件"]
    F -->|"是"| G{"列级 min/max 与谓词相交？"}
    G -->|"否"| Z["按列统计跳过该文件"]
    G -->|"是"| H["生成 FileScanTask 并并行扫描"]
```

### 3.8 仓库配置到表格式的映射

`pipelines/batch/bronze_to_iceberg.py` 的 `ensure_table()` 一次性把第 3 章的关键决策固化下来：

```sql
CREATE TABLE IF NOT EXISTS lakehouse.silver.events (
    event_id STRING NOT NULL,
    event_type STRING NOT NULL,
    ts TIMESTAMP NOT NULL,
    source STRING NOT NULL,
    payload STRING NOT NULL
)
USING iceberg
PARTITIONED BY (days(ts))
TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'zstd'
)
```

| DDL 片段 | 含义 | 对应章节 |
| --- | --- | --- |
| `USING iceberg` | 使用 Iceberg 表实现（由 catalog 属性解析到 `SparkCatalog`） | 第 4 章 |
| `PARTITIONED BY (days(ts))` | 隐藏分区：按事件时间的天（UTC）切分 | 3.4 |
| `format-version = '2'` | 行级删除能力、sequence number；兼容主流引擎 | 3.1 |
| `write.format.default = parquet` | 数据文件格式为 Parquet（可读而不可被 Hive 直接当表读，需走 Iceberg） | 3.1 |
| `write.parquet.compression-codec = zstd` | 更高压缩比、读写性能均衡，降低 GCS 存储与扫描成本 | 第 6 章 |
| 所有列 `NOT NULL` | 重申事件契约；写入前 Dataflow 已做字段边界校验 | 第 4、5 章 |

### 3.9 本章实验（精简版，完整版见 Lab 6）

目标：在独立的实验表上体验 Schema 演化与隐藏分区的效果，不污染生产表 `silver.events`。

通过 Lab 3 的 `run_sql.py` 提交以下 SQL（一条 `--sql` 内用分号分隔）：

```sql
CREATE NAMESPACE IF NOT EXISTS lakehouse.sandbox;
CREATE TABLE IF NOT EXISTS lakehouse.sandbox.events_lab (
    event_id STRING NOT NULL,
    event_type STRING NOT NULL,
    ts TIMESTAMP NOT NULL,
    source STRING NOT NULL,
    payload STRING NOT NULL
) USING iceberg PARTITIONED BY (days(ts))
TBLPROPERTIES ('format-version' = '2');

INSERT INTO lakehouse.sandbox.events_lab VALUES
    ('lab-1', 'page_view', TIMESTAMP '2026-12-19 10:00:00', 'web', '{"url":"/home"}'),
    ('lab-2', 'click',     TIMESTAMP '2026-12-20 11:00:00', 'app', '{"btn":"buy"}');

ALTER TABLE lakehouse.sandbox.events_lab ADD COLUMN device STRING;
SELECT event_id, device FROM lakehouse.sandbox.events_lab;

SELECT partition, record_count, file_size_in_bytes
FROM lakehouse.sandbox.events_lab.files;
SELECT * FROM lakehouse.sandbox.events_lab.partitions;
```

**预期观察**：

- 加列后旧数据可读，`device` 为 `NULL`；`.files` 中两个数据文件分别落在两个分区（`days(ts)` 为 2026-12-19 与 2026-12-20）；
- `.partitions` 按分区汇总记录数；`VERSION AS OF` 旧快照时使用的是快照当时的 Schema（第 4.7 节）。

### 本章小结与自测题

**小结**：v2 用删除文件实现行级删除，position delete 按位置、equality delete 按值；COW 读快写慢、MOR 写快读慢且需要压缩；隐藏分区把分区变换从查询中隐藏；sort order 与列统计决定裁剪效果；乐观并发让多写入者在提交阶段检测冲突并重试；manifest list → manifest → 文件统计构成三级裁剪。

1. Position delete 与 equality delete 的 sequence number 生效边界有什么不同？为什么 equality delete 不能作用于同一提交的数据文件？
2. 一张每天写入 2GB、查询总是按天过滤的表，应该按 `days(ts)` 还是 `hours(ts)` 分区？如果用 `hours(ts)` 会带来什么问题？
3. 仓库的 `MERGE INTO` 默认会产生 delete 文件吗？为什么？如何改成 Merge-on-Read？
4. manifest list 与 manifest 各自携带什么统计信息？查询 `WHERE event_type = 'x'` 时哪一级能跳过文件？

---

## 第 4 章 查询与写入工程

> 难度：L2–L3 ｜ 实验：端到端运行批处理与维护（对应第 10 章 Lab 2 / Lab 4 / Lab 5）

### 4.1 Spark 与 Iceberg 的连接配置

仓库通过 Dataproc Serverless 的 `runtimeConfig.properties` 注入 Iceberg 依赖与 REST Catalog 配置（`infra/orchestration.tf` 的 `local.batch_properties`），手动作业时需要传入同一组参数：

```hcl
batch_properties = {
  "spark.jars.packages"                                            = "${var.iceberg_spark_runtime},${var.iceberg_gcp_bundle}"
  "spark.sql.extensions"                                           = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
  "spark.sql.defaultCatalog"                                       = var.catalog_id
  "spark.sql.catalog.${var.catalog_id}"                            = "org.apache.iceberg.spark.SparkCatalog"
  "spark.sql.catalog.${var.catalog_id}.type"                       = "rest"
  "spark.sql.catalog.${var.catalog_id}.uri"                        = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
  "spark.sql.catalog.${var.catalog_id}.warehouse"                  = local.catalog_warehouse
  "spark.sql.catalog.${var.catalog_id}.io-impl"                    = "org.apache.iceberg.gcp.gcs.GCSFileIO"
  "spark.sql.catalog.${var.catalog_id}.header.x-goog-user-project" = var.project_id
}
```

| 属性 | 作用 | 仓库取值 |
| --- | --- | --- |
| `spark.jars.packages` | 加载与 Spark 4.0 / Scala 2.13 匹配的 Iceberg 运行时与 GCP bundle | `org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1`、`org.apache.iceberg:iceberg-gcp-bundle:1.10.1` |
| `spark.sql.extensions` | 启用 Iceberg SQL 扩展（MERGE/ALTER 等语法扩展；Spark 4.0 中存储过程可原生运行但参数名大小写敏感） | `IcebergSparkSessionExtensions` |
| `spark.sql.defaultCatalog` | 未写 catalog 前缀时默认使用 `lakehouse`，所以 `silver.events` 等价 `lakehouse.silver.events` | `lakehouse` |
| `...catalog.<id>` | 指定 catalog 实现类 | `org.apache.iceberg.spark.SparkCatalog` |
| `...<id>.type` | 使用 REST Catalog 协议 | `rest` |
| `...<id>.uri` | 远端 REST Catalog 端点 | `https://biglake.googleapis.com/iceberg/v1/restcatalog` |
| `...<id>.warehouse` | BigLake catalog 的 warehouse 逻辑标识 | `bl://projects/<project>/catalogs/<catalog>` |
| `...<id>.io-impl` | 用 `iceberg-gcp-bundle` 的 `GCSFileIO` 读写 GCS（支持 vended credentials） | `org.apache.iceberg.gcp.gcs.GCSFileIO` |
| `...<id>.header.x-goog-user-project` | REST 请求附带配额/计费项目头 | `<project-id>` |

Python 侧对应 `build_spark()`：

```python
return (
    SparkSession.builder.appName("lakehouse-bronze-to-iceberg")
    .config(f"spark.sql.catalog.{args.catalog}", "org.apache.iceberg.spark.SparkCatalog")
    .config(f"spark.sql.catalog.{args.catalog}.type", "rest")
    .config(f"spark.sql.catalog.{args.catalog}.uri", args.rest_uri)
    .config(f"spark.sql.catalog.{args.catalog}.warehouse", args.warehouse)
    .config(f"spark.sql.catalog.{args.catalog}.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO")
    .config(f"spark.sql.catalog.{args.catalog}.header.x-goog-user-project", args.project)
    .config("spark.sql.defaultCatalog", args.catalog)
    .getOrCreate()
)
```

> 说明：脚本自身没有硬编码 `spark.jars.packages` 与 `spark.sql.extensions`，它们由提交参数注入（见 `infra/workflows/submit_batch.yaml` 的 `runtimeConfig.properties`）。因此**手工提交任何 Iceberg SQL 脚本时都必须带上同样的属性**，否则会出现找不到 `SparkCatalog` 类或 `MERGE`/`CALL` 不被识别的问题。

### 4.2 读：SQL、DataFrame、时间旅行与元数据表

**基础 SQL**（在 `lakehouse` 为默认 catalog 的会话中）：

```sql
-- 最近一天的行数
SELECT count(*) AS rows_24h
FROM lakehouse.silver.events
WHERE ts >= current_timestamp() - INTERVAL 1 DAY;

-- 按类型聚合（触发列裁剪与分区裁剪：注意过滤条件写在源列 ts 上）
SELECT event_type, count(*) AS cnt
FROM lakehouse.silver.events
WHERE ts >= TIMESTAMP '2026-12-01 00:00:00'
GROUP BY event_type
ORDER BY cnt DESC
LIMIT 20;
```

**时间旅行**（Spark SQL 支持 `VERSION AS OF` / `TIMESTAMP AS OF`，Spark 4.0 同样支持 `FOR SYSTEM_VERSION AS OF` / `FOR SYSTEM_TIME AS OF`）：

```sql
-- 回到指定 snapshot-id
SELECT * FROM lakehouse.silver.events VERSION AS OF 1234567890123456789;

-- 回到某个时间点
SELECT * FROM lakehouse.silver.events TIMESTAMP AS OF '2026-12-19 02:15:00';

-- 时间旅行使用快照当时的 Schema；指定 branch/tag 时使用表当前 Schema
SELECT * FROM lakehouse.silver.events VERSION AS OF 'nightly-backup';
```

**DataFrame 读取**（含增量读）：

```python
# 指定快照
spark.read.option("snapshot-id", "1234567890123456789").format("iceberg").load("lakehouse.silver.events")

# 指定时间点（毫秒）
spark.read.option("as-of-timestamp", "1766000000000").format("iceberg").load("lakehouse.silver.events")

# 增量读：start 独占、end 包含，仅支持 append 操作
spark.read.format("iceberg") \
    .option("start-snapshot-id", "<snapshot-a>") \
    .option("end-snapshot-id", "<snapshot-b>") \
    .load("lakehouse.silver.events")
```

**元数据表**一览（用于巡检与排障，第 6 章会给出 SQL 模板）：

| 元数据表 | 内容 | 典型用途 |
| --- | --- | --- |
| `history` | 快照成为当前快照的记录（含 `is_current_ancestor`） | 判断是否发生过回滚 |
| `metadata_log_entries` | 历史 `metadata.json` 文件及当时的快照号、schema id、sequence number | 追踪元数据增长、定位旧元数据文件 |
| `snapshots` | 所有有效快照及其 `summary` | 查看写入量、操作类型 |
| `entries` | 当前快照的 manifest 条目（含 `status`、`sequence_number`、`data_file`、`readable_metrics`） | 排查删除文件、序列号 |
| `files` | 当前快照引用的全部数据/删除文件与统计 | 小文件诊断、分区分布 |
| `manifests` | 当前快照的 manifest 文件及分区摘要 | 判断 manifest 数量是否过多 |
| `partitions` | 分区级汇总（记录数、文件数、大小） | 检查分区倾斜与分区膨胀 |

### 4.3 写：INSERT / INSERT OVERWRITE / MERGE INTO

- `INSERT INTO`：追加新数据文件，生成 `append` 快照；
- `INSERT OVERWRITE`：覆盖写入，生成 `overwrite` 快照；静态覆盖（带分区条件）与动态覆盖（按输入数据分区替换）的行为受 Spark 配置影响，生产脚本中务必明确要覆盖的分区范围，避免误清全表；
- `MERGE INTO`：按条件合并源与目标，可包含 `WHEN MATCHED ... UPDATE`、`WHEN NOT MATCHED ... INSERT`、`WHEN MATCHED ... DELETE` 等子句。Iceberg 表在默认 COW 模式下会把受影响的数据文件重写为新文件；在 MOR 模式下会写出 delete 文件与小数据文件。MERGE 产生的快照 `operation` 为 `overwrite`。

仓库使用的 MERGE 语句（`pipelines/batch/bronze_to_iceberg.py`）：

```sql
MERGE INTO lakehouse.silver.events AS target
USING staged_events AS source
ON target.event_id = source.event_id
WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

语义拆解：

| 子句 | 行为 | 幂等性含义 |
| --- | --- | --- |
| `ON target.event_id = source.event_id` | 以业务主键 `event_id` 关联 | 同一事件重复投递只会命中同一行 |
| `WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET *` | 仅当来源记录时间不早于目标才覆盖所有列 | 防止旧数据/乱序重试把新记录"回退"成旧记录 |
| `WHEN NOT MATCHED THEN INSERT *` | 新 `event_id` 直接插入 | 重叠窗口重复扫描不会产生重复行 |

> 工程取舍：`>=` 允许"同一 `ts` 但载荷更新"的记录覆盖目标（例如上游在同一毫秒补发修正字段）；如果希望严格减少重写，可改为 `>`，但要接受同一 `ts` 的修正不再生效。换用 `>=` 还是 `>` 应写进数据契约评审。

### 4.4 去重窗口与幂等批设计：逐段走读 `bronze_to_iceberg.py`

**① 入口与参数校验**

```python
table_parts = args.table.split(".")
if len(table_parts) != 3:
    raise SystemExit(f"--table 必须是 <catalog>.<namespace>.<table>，当前为 {args.table}")
catalog, namespace, _ = table_parts
if catalog != args.catalog:
    raise SystemExit(...)
```

强制 `--table` 为三段式且 catalog 与 `--catalog` 一致，避免误写到默认 catalog 之外的表。

**② 计算 lookback 窗口并列出最近文件**

```python
now = datetime.now(timezone.utc)
start_ms = int((now - timedelta(hours=args.lookback_hours)).timestamp() * 1000)
end_ms = int((now + timedelta(minutes=5)).timestamp() * 1000)

files = list_recent_parquet(spark, args.bronze_path.rstrip("/"), start_ms, end_ms)
print(f"[bronze-to-iceberg] lookback files: {len(files)}", flush=True)
if not files:
    return
```

`list_recent_parquet()` 通过 Hadoop FileSystem API 对 `--bronze-path` 做**单层目录列举**，只保留修改时间落在 `[now - lookback, now + 5min)` 且以 `.parquet` 结尾的文件。`+5 分钟` 是给集群间时钟偏差留的余量；没有文件时直接返回（幂等空跑，不建表、不提交）。

**③ 幂等建表**

```python
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
spark.sql(f"CREATE TABLE IF NOT EXISTS {qualified_table} (...) USING iceberg ...")
```

只有确实发现 bronze 文件时才执行 `ensure_table`，避免空跑时也在 catalog 里创建空表/空命名空间。

**④ 读取与批内去重**

```python
raw_df = spark.read.parquet(*files)
staged_df = dedupe_batch(raw_df)
staged_df.createOrReplaceTempView("staged_events")
```

```python
def dedupe_batch(raw_df):
    window = Window.partitionBy("event_id").orderBy(F.col("ts").desc())
    return (
        raw_df.select("event_id", "event_type", "ts", "source", "payload")
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
```

- `spark.read.parquet(*files)` 只碰本次窗口内的文件，扫描量与 lookback 成正比；
- `dedupe_batch` 按 `event_id` 分组、`ts` 降序取第一条：同一批里重复投递的事件只保留最新一条，降低 `MERGE` 的更新冲突与写放大；
- 只选择 5 个契约列：`payload` 已是紧凑 JSON 字符串，列投影也能让 Parquet 只读需要的列。

**⑤ MERGE 与结果统计**

```python
spark.sql(f"""
    MERGE INTO {args.table} AS target
    USING staged_events AS source
    ON target.event_id = source.event_id
    WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
total = spark.table(args.table).count()
print(f"[bronze-to-iceberg] merged into {args.table}, total rows: {total}", flush=True)
```

`spark.table(...).count()` 仅用于日志观测（注意：对大表来说这是一次全表扫描，规模增长后应改为查元数据汇总或去掉，见第 6 章调优建议）。

```mermaid
flowchart LR
    A["Cloud Workflows 提交作业"] --> B["list_recent_parquet<br/>按文件修改时间过滤 lookback 窗口"]
    B -->|"0 个文件"| Z["直接退出（空跑幂等）"]
    B -->|"N 个文件"| C["ensure_table<br/>CREATE NAMESPACE/TABLE IF NOT EXISTS"]
    C --> D["spark.read.parquet(*files)"]
    D --> E["dedupe_batch<br/>row_number() over event_id order by ts desc"]
    E --> F["createOrReplaceTempView staged_events"]
    F --> G["MERGE INTO lakehouse.silver.events"]
    G --> H["输出 total rows 日志"]
```

**幂等性分析：任意一步失败后重跑会怎样？**

| 失败位置 | 表中状态 | 重跑结果 |
| --- | --- | --- |
| 列举文件之前 | 无变化 | 正常执行 |
| 读 Parquet 阶段 | 无变化（未提交） | 正常执行 |
| MERGE 规划/写数据文件阶段 | 只有未提交的孤立文件，对读者不可见 | 正常执行；孤立文件后续可由孤儿清理回收 |
| MERGE 提交阶段（冲突/超时） | 可能已提交也可能未提交 | 重跑时同一窗口重新去重并 MERGE：已提交则走 `MATCHED` 且 `ts` 相等，不改变结果；未提交则正常插入 |
| 统计 total rows 阶段 | 已提交 | 重跑结果不变 |

### 4.5 分区变换、文件大小与压缩

- **分区**：`days(ts)` 对当前规模是合理选择：每次批处理回看 24 小时，通常只跨 1–2 个日分区；如果一天写入量很小（几 MB），日分区会产生大量小文件，可考虑按月或暂不分区；如果一天写入量很大且查询按小时过滤，再考虑 `hours(ts)`。
- **文件大小**：仓库 DDL 没有设置 `write.target-file-size-bytes`，单个写入文件大小以 Iceberg 默认目标为准；流式窗口产生的零星数据经 MERGE 后每分区文件可能很小，由每周维护的 `target-file-size-bytes=134217728`（128MB）收敛。
- **压缩**：bronze 与 silver 都使用 Zstd。Parquet 的 row group 默认 128MB，Zstd 在压缩比与解压速度之间较均衡，适合"存多读多"的湖存储；对 CPU 非常敏感的临时作业可通过 `write.parquet.compression-codec` 切换到 `snappy`，但仓库统一用 Zstd 以降低 GCS 存储与扫描成本。

### 4.6 Schema 演化

Spark SQL 语法示例（在实验表上执行更安全）：

```sql
-- 加列（可空）
ALTER TABLE lakehouse.silver.events ADD COLUMN device STRING;

-- 改名（基于 field id，历史文件自动按新名字读取）
ALTER TABLE lakehouse.silver.events RENAME COLUMN source TO src;

-- 放宽类型（只允许安全放宽，如 INT -> BIGINT）
ALTER TABLE lakehouse.silver.events ALTER COLUMN payload TYPE STRING;

-- 删列（历史文件物理列仍在，只是不再映射）
ALTER TABLE lakehouse.silver.events DROP COLUMN device;
```

生产注意事项：

1. **加 `NOT NULL` 列**需要默认值或先以可空列加、回填后再收紧（v3 支持列默认值，但本仓库固定 v2，因此保持"可空加列"最稳妥）。
2. **写端脚本与 Schema 必须同步**：`bronze_to_iceberg.py` 的 `dedupe_batch` 显式 `select` 5 个列，且 MERGE 使用 `INSERT *` / `UPDATE SET *`。如果在目标表上加了新列而没有同步修改源视图，Spark 按目标列展开星号时可能因源缺失该列而分析失败；需要在源 DataFrame 中补 `lit(None).cast(...)` 列，或者先改脚本再发布。把 Schema 变更与批处理脚本变更放在同一次发布中评审。
3. **改名/删列对下游的影响**：Iceberg 只保证表能读，下游 SQL（ClickHouse 同步、BI 查询）仍需同步更新；字段 id 不会复用，删列后旧数据仍保留在历史文件中，符合合规删除要求时需按第 8 章"物理删除"流程处理。

### 4.7 时间旅行与回滚

```sql
-- 1) 查看快照，找到要回到的 snapshot_id
SELECT snapshot_id, parent_id, operation, committed_at
FROM lakehouse.silver.events.snapshots
ORDER BY committed_at DESC
LIMIT 10;

-- 2) 时间旅行验证（只读，不改表）
SELECT count(*) FROM lakehouse.silver.events VERSION AS OF <snapshot_id>;

-- 3) 回滚到指定快照（存储过程；参数名在 Spark 4.0 区分大小写，按小写书写）
CALL lakehouse.system.rollback_to_snapshot(
    table => 'silver.events',
    snapshot_id => <snapshot_id>
);

-- 或回滚到某个时间点
CALL lakehouse.system.rollback_to_timestamp(
    table => 'silver.events',
    timestamp => TIMESTAMP '2026-12-19 02:15:00'
);
```

说明：

- 回滚会生成一个新的元数据状态，把当前快照指针指回目标快照；原当前快照不再是当前状态的后继，在 `.history` 中其 `is_current_ancestor` 变为 `false`。
- 仓库 [operations.md](../../../docs/operations.md) 提示：BigLake/Lakehouse REST Catalog 对存储过程的支持需在真实项目验证（[README.md](../../../README.md) 的"已知限制"也提到首次部署需验证存储过程支持）。若 `rollback_to_snapshot` 不可用，替代方案是时间旅行导出数据后覆盖写回，或从 bronze 重跑批处理（第 7.4 节）。
- 回滚目标快照必须仍在保留窗口内：`expire_snapshots` 之后无法再回到被清理的快照，详见第 7.5 节。

### 4.8 逐段走读 `iceberg_maintenance.py`

维护脚本同样由 Cloud Workflows 以相同 `runtimeConfig.properties` 提交，参数默认值：`--retain-days=7`、`--retain-last-snapshots=5`、`--min-input-files=5`、`--target-file-size-bytes=134217728`（128MB）。

**① Spark 构建与表名校验**：与批处理脚本一致，要求 `--table` 为 `<catalog>.<namespace>.<table>`；因为设置了默认 catalog，过程调用时传入 `namespace.table` 即可（脚本中 `qualified = f"{namespace}.{table_name}"` 即 `silver.events`）。

**② `rewrite_data_files`：合并小文件**

```python
rewrite_sql = f"""
    CALL {catalog}.system.rewrite_data_files(
        table => '{qualified}',
        strategy => 'binpack',
        options => map(
            'min-input-files', '{args.min_input_files}',
            'target-file-size-bytes', '{args.target_file_size_bytes}',
            'partial-progress.enabled', 'true',
            'max-concurrent-file-group-rewrites', '4'
        )
    )
"""
rewrite_result = spark.sql(rewrite_sql).collect()
print(f"[maintenance] rewrite_data_files: {rewrite_result}", flush=True)
```

| 参数 | 仓库取值 | 含义 |
| --- | --- | --- |
| `strategy` | `binpack` | 只把小文件装箱合并成大文件，不重排数据（另有 `sort` 策略可按排序规则重写） |
| `min-input-files` | `5` | 一个文件组内少于 5 个输入文件就不值得重写，避免无意义的读写 |
| `target-file-size-bytes` | `134217728` | 合并目标 128MB/文件（Iceberg 该选项默认 512MB，仓库显式调小以适应规模） |
| `partial-progress.enabled` | `true` | 按文件组分批提交中间结果，长任务失败不必从头再来，也减少单次提交的冲突窗口 |
| `max-concurrent-file-group-rewrites` | `4` | 最多并行重写 4 个文件组，控制 Dataproc 资源与 GCS 请求压力 |

其它常用选项（仓库未设置，调优时可用）：`max-file-group-size-bytes`（文件组上限，默认 100GB）、`partial-progress.max-commits`（中间提交上限，默认 10）、`rewrite-job-order`（`bytes-asc`/`bytes-desc`/`files-asc`/`files-desc`/`none`）、`where`（仅重写指定分区）、`delete-file-threshold`（默认 2147483647，即默认不把带 delete 文件的数据文件纳入重写；MOR 表可下调为 1 以物化删除）。详细说明见第 6.2 节。

**③ `expire_snapshots`：清理过期快照**

```python
expire_sql = f"""
    CALL {catalog}.system.expire_snapshots(
        table => '{qualified}',
        older_than => TIMESTAMPADD(DAY, -{args.retain_days}, current_timestamp()),
        retain_last => {args.retain_last_snapshots}
    )
"""
expire_result = spark.sql(expire_sql).collect()
print(f"[maintenance] expire_snapshots: {expire_result}", flush=True)
```

- 同时满足"早于 7 天"且"不在最近 5 个快照之内"的旧快照会被移除，其独占的数据文件、manifest、manifest list 一并删除；仍被最新快照或其他引用（分支/标签）需要的文件永不删除；
- 输出中包含 `deleted_data_files_count`、`deleted_manifest_files_count` 等计数，可写入日志用于趋势监控；
- **顺序很重要**：先 `rewrite_data_files` 再 `expire_snapshots`，这样被合并掉的旧小文件在压缩提交后不再被任何快照引用，可在同一次维护中被清理；如果反过来，旧小文件可能仍被刚刚过期前的快照引用，要多等一周。

**④ 失败处理**：脚本注释明确说明，若 REST Catalog 暂不支持某个存储过程，作业会以非零退出码失败，在 Workflow 执行日志中可见错误；此时可拆分步骤（例如只执行 `expire_snapshots`），对应 [operations.md](../../../docs/operations.md) §7.5 的 Runbook。

### 4.9 常见写入陷阱

| 陷阱 | 症状 | 规避方式 |
| --- | --- | --- |
| 过度分区 | 单分区文件很多但每个很小，`.files` 平均大小远低于目标 | 按数据量选粒度；`days` 仅适合日增量足够大的表 |
| 流式小文件 | 每分钟一个 Parquet，`MERGE` 后分区内文件数持续上涨 | 保持 60s 窗口不盲目调小；每周压缩；数据量增大后评估把维护改为每日 |
| MERGE 写放大 | COW 下每次 MERGE 都重写命中文件；`ON` 条件无裁剪时扫描全表 | 控制窗口与批内去重；大表可考虑 MOR + 压缩，但需评估读端 |
| 同 ts 重复记录的确定性 | `row_number()` 只按 `ts desc` 排序，若同一 `event_id` 同一 `ts` 有多条不同载荷，取哪条不确定 | 若契约允许同毫秒修正，在排序中增加确定性的 tie-breaker 列 |
| `INSERT OVERWRITE` 误覆盖 | 忘记分区条件导致整表被替换 | 明确覆盖范围；线下演练；用快照回滚兜底 |
| 时区导致分区漂移 | 本地时区会话让 `days(ts)` 边界与 UTC 不一致 | 固定 `spark.sql.session.timeZone=UTC` |
| 作业间时钟/时区不一致 | lookback 漏文件或重复读 | 统一 UTC；保留 `+5 分钟` 余量；必要时增大 lookback |

### 4.10 本章实验（精简版）

```bash
# 端到端：发测试事件 → 入湖 → 维护（完整步骤与预期输出见 Lab 2 与 Lab 4）
make smoke
sleep 70   # 等待 Dataflow 60s 窗口落盘
make batch-run
make maintenance-run
```

**预期观察**：批处理日志出现 `lookback files: N` 与 `merged into lakehouse.silver.events, total rows: M`；维护日志出现 `rewrite_data_files` 与 `expire_snapshots` 的结果行；重复执行 `make batch-run` 后行数不重复增长。

### 本章小结与自测题

**小结**：所有 Spark 作业通过同一组 REST Catalog 属性接入 Iceberg；读支持 SQL/DataFrame/时间旅行/元数据表；写以 MERGE 幂等合并为核心；`bronze_to_iceberg.py` 用"文件修改时间 lookback + 批内去重 + `source.ts >= target.ts` MERGE"实现可重跑；`iceberg_maintenance.py` 先压缩再过期快照。

1. `make batch-run` 在同一窗口被手动执行两次，表里会出现重复的 `event_id` 吗？为什么？
2. `dedupe_batch` 使用 `row_number() over (partition by event_id order by ts desc)`，它解决了什么问题？在什么数据下结果可能不确定？
3. `rewrite_data_files` 的 `partial-progress.enabled=true` 对长任务有什么好处？
4. 为什么维护脚本先执行 `rewrite_data_files` 再执行 `expire_snapshots`？反过来会怎样？
5. 如果要在 `silver.events` 上增加一个 `device STRING` 列，需要同步修改哪些地方？

---

## 第 5 章 GCP 上的部署架构

> 难度：L3 生产实战 ｜ 实验：Catalog 与基础设施预检（对应第 10 章 Lab 1）

### 5.1 总体架构

本仓库的 Iceberg 湖存储由五个托管组件协作：**GCS（数据与元数据对象）**、**Lakehouse Runtime Catalog（原 BigLake Metastore，提供 Iceberg REST Catalog 与元数据存储）**、**Dataproc Serverless（Spark 批处理与维护）**、**Dataflow（流式写 bronze 与 ClickHouse）**、**Cloud Scheduler + Cloud Workflows（编排）**；全部基础设施由 Terraform 描述。

```mermaid
flowchart TB
    subgraph ACCESS["接入层"]
        UP["业务系统"] -->|"JSON 事件"| PS["Pub/Sub<br/>lakehouse-dev-events-raw"]
    end
    subgraph STREAM["流处理 Dataflow"]
        PS --> DF["ingest.py<br/>lakehouse-streaming SA"]
        DF -->|"60s 窗口 Zstd Parquet"| BZ[("GCS bronze/events")]
        DF -->|"4s 窗口批量写"| CH[("ClickHouse on GKE")]
        DF -->|"死信 JSONL"| DL[("GCS deadletter/events")]
    end
    subgraph ORCH["编排"]
        CS["Cloud Scheduler<br/>lakehouse-scheduler SA"] --> WF["Cloud Workflows<br/>lakehouse-orchestrator SA"]
        WF -->|"batches.create 并轮询"| DP["Dataproc Serverless runtime 2.3<br/>lakehouse-batch SA"]
    end
    subgraph LAKE["Iceberg 湖存储"]
        CAT["Lakehouse REST Catalog<br/>biglake.googleapis.com/iceberg/v1/restcatalog"]
        WH[("GCS lakehouse/ warehouse")]
        DP -->|"MERGE / 存储过程"| CAT
        CAT -->|"元数据 + vended credentials"| WH
    end
    BZ -->|"lookback 窗口读取"| DP
    CH -.-> BI["BI / 应用查询"]
    WH -.->|"外部读取"| OTHER["BigQuery / Trino / ClickHouse"]
    TF["Terraform infra/"] -.->|"API、IAM、GCS、Scheduler、Workflows"| ORCH
    TF -.-> CAT
```

| 组件 | 职责 | 关键配置/文件 |
| --- | --- | --- |
| GCS 桶 `gs://<bucket>/` | 存放 bronze 原始事件、Iceberg warehouse、批处理脚本、临时文件 | [storage.tf](../../../infra/storage.tf)：统一桶级访问、禁止公开访问、开启版本化、生命周期降冷 |
| Lakehouse REST Catalog `lakehouse` | 表元数据存储与 REST 协议接入；客户端不直连元数据库 | [bootstrap.sh](../../../scripts/bootstrap.sh)：`gcloud biglake iceberg catalogs create` |
| Dataproc Serverless | 运行 `bronze_to_iceberg.py` 与 `iceberg_maintenance.py`，按需计费无常驻集群 | [orchestration.tf](../../../infra/orchestration.tf)：`runtimeConfig.version = 2.3` |
| Cloud Workflows | 调用 Dataproc Batch API 提交作业、每 30 秒轮询 operation 直到完成/失败 | [submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) |
| Cloud Scheduler | 两个 cron 触发器（每日入湖、每周维护），UTC 时区 | [orchestration.tf](../../../infra/orchestration.tf)：`batch_schedule`、`weekly_maintenance_schedule` |
| Dataflow | 常驻流式作业，写 bronze 与 ClickHouse | [ingest.py](../../../pipelines/streaming/ingest.py)、[Makefile](../../../Makefile) `stream-deploy` |

> 产品命名提示：Google Cloud 已将 BigLake Metastore 更名为 **Lakehouse runtime catalog**（BigLake API 与 `roles/biglake.editor` 等继续沿用），将 Dataproc Serverless 纳入 **Managed Service for Apache Spark** 品牌；本仓库的代码、命令（`gcloud biglake ...`、`gcloud dataproc batches submit ...`、`roles/biglake.editor`）保持兼容。官方链接见附录 C。

### 5.2 GCS 仓库布局与生命周期

```text
gs://<project>-lakehouse-<env>/
├── bronze/events/            # Dataflow 写入的原始 Parquet（Zstd，60s 窗口）
├── deadletter/events/        # 解析失败 JSONL（保留用于排障与回放）
├── lakehouse/                # Iceberg warehouse 默认位置（catalog --default-location）
│   └── ...                   # 各表的 metadata/、data/ 目录（由 Iceberg/catalog 生成）
├── pipelines/                # 批处理脚本：bronze_to_iceberg.py、iceberg_maintenance.py
└── temp/                     # Dataflow staging/temp，7 天后自动删除
```

[storage.tf](../../../infra/storage.tf) 中的生命周期规则直接决定成本与恢复窗口：

| 规则 | 作用范围 | 动作 | 影响 |
| --- | --- | --- | --- |
| `age = 30` 且前缀 `bronze/` | bronze 原始文件 | 转 `NEARLINE` | 30 天前的原始事件读取延迟/取回成本上升，但仍可回填 |
| `age = 90` 且前缀 `bronze/` | bronze 原始文件 | 转 `COLDLINE` | 极冷归档，适合极长回填窗口 |
| `age = 7` 且前缀 `temp/` | 临时文件 | 删除 | Dataflow 临时数据自动清理 |
| `num_newer_versions = 3` 且 `ARCHIVED` | 桶内所有对象的非当前版本 | 删除 | 版本化只保留最近 3 个旧版本，控制版本化成本，也限定了 GCS 级"误删回退"的深度 |

注意：`lakehouse/` 前缀**没有**降冷规则，因为 Iceberg 元数据与近期数据会被频繁访问；`bronze/` 降冷后若要执行长窗口回填，读取成本需要纳入预算。

### 5.3 Catalog 与 Warehouse 标识

[scripts/bootstrap.sh](../../../scripts/bootstrap.sh) 以幂等方式创建 catalog（已存在则跳过）：

```bash
gcloud biglake iceberg catalogs create "${CATALOG_ID}" \
  --project "${PROJECT_ID}" \
  --catalog-type biglake \
  --default-location "gs://${BUCKET}/lakehouse" \
  --credential-mode vended-credentials
```

| 概念 | 取值 | 说明 |
| --- | --- | --- |
| Catalog 名 | `lakehouse`（`CATALOG_ID`） | Spark 中作为 catalog 前缀 |
| REST 端点 | `https://biglake.googleapis.com/iceberg/v1/restcatalog` | 所有读写引擎统一走此端点 |
| Warehouse 逻辑标识 | `bl://projects/<project>/catalogs/<catalog>` | 传入 Spark catalog 的 `warehouse` 属性；`bl://` 是 catalog 的命名空间标识，不是普通文件 URI |
| 默认数据位置 | `gs://<bucket>/lakehouse` | 建表时若 catalog 分配表位置，则位于此默认位置之下 |
| 凭证模式 | `vended-credentials` | 由 catalog 向客户端下发短期、表范围的 GCS 凭证（见 5.4、8.2） |

### 5.4 认证与授权流程

```mermaid
sequenceDiagram
    autonumber
    participant DP as Dataproc Serverless 运行时<br/>lakehouse-batch SA
    participant CAT as Lakehouse REST Catalog
    participant IAM as Google IAM
    participant GCS as GCS 桶
    DP->>CAT: loadTable 请求 + header x-goog-user-project=project-id
    CAT->>IAM: 校验调用者身份与 roles/biglake.editor
    CAT-->>DP: 表元数据 + 配置（含短期 storage credentials）
    DP->>GCS: 使用下发的凭证读写表目录下的元数据与数据文件
    CAT->>IAM: 校验凭证下发范围（由 batch SA 权限降级而来）
```

要点：

1. **运行时身份**：Dataproc Batch 的 `environmentConfig.execution.serviceAccount` 设为 `lakehouse-batch@<project>.iam.gserviceaccount.com`（见 [submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)）。Spark driver/executor 通过该 SA 的 ADC 访问 Google API，无需静态密钥。
2. **`header.x-goog-user-project`**：REST 请求的配额/计费项目头，仓库取值为项目 ID；没有它可能因配额项目缺失而被拒绝。
3. **vended credentials**：catalog 校验调用者有 `roles/biglake.editor` 后，返回**表范围、短期**的 GCS 凭证（由调用者对桶的权限降级 scoped 而来）。因此 `lakehouse-batch` **同时**需要 `roles/biglake.editor` 与桶的 `roles/storage.objectAdmin`（见 [iam.tf](../../../infra/iam.tf)）。
4. **访问委派头**：BigLake/Lakehouse 的 vended-credentials 模式文档要求客户端在 REST 请求中携带 `X-Iceberg-Access-Delegation: vended-credentials`，Iceberg 客户端可通过 `spark.sql.catalog.<catalog>.header.X-Iceberg-Access-Delegation=vended-credentials` 注入。仓库当前属性未显式设置该项；首次在真实项目验证时，若 `loadTable` 返回的配置中没有 `storage-credentials` 或出现 GCS 403，应优先检查/补充该属性（与 README "已知限制"一致）。

[infra/iam.tf](../../../infra/iam.tf) 的关键授权：

| 服务账号 | 关键角色 | 用途 |
| --- | --- | --- |
| `lakehouse-batch` | `roles/biglake.editor`、`roles/dataproc.worker`、桶 `roles/storage.objectAdmin` | 批处理读写 Iceberg 与 GCS |
| `lakehouse-orchestrator` | `roles/dataproc.editor`、桶 `roles/storage.objectViewer`、对 `lakehouse-batch` 的 `iam.serviceAccountUser` | 提交作业并校验 `mainPythonFileUri` 可读 |
| `lakehouse-scheduler` | `roles/workflows.invoker`、对 `lakehouse-orchestrator` 的 `iam.serviceAccountUser` | 定时触发工作流 |
| `lakehouse-streaming` | `roles/dataflow.worker`、`roles/pubsub.subscriber`、桶 `roles/storage.objectAdmin`、写入 Secret 的 `secretmanager.secretAccessor` | Dataflow 写 bronze 与 ClickHouse |
| `lakehouse-clickhouse` | 桶 `roles/storage.objectViewer` + Workload Identity | ClickHouse Pod 读取对象 |

### 5.5 网络路径

```mermaid
flowchart LR
    subgraph VPC["VPC lakehouse-dev-vpc"]
        SUB["子网 10.10.0.0/20<br/>private_ip_google_access = true"]
        DFW["Dataflow workers"] --> SUB
        GKE["GKE 私有节点"] --> SUB
        SUB -->|"Private Google Access"| API["Google APIs<br/>GCS / Lakehouse Catalog / Pub/Sub / Dataproc"]
        SUB -->|"Cloud NAT 按量"| NET["公网（镜像拉取等）"]
        DFW -->|"同 VPC 内网"| CHLB["ClickHouse Internal LB"]
    end
```

- [network.tf](../../../infra/network.tf)：自定义 VPC + 子网开启 `private_ip_google_access`，私有节点无需公网 IP 即可访问 Google API；Cloud NAT 仅用于必要出网。
- GKE：私有节点、私有控制面（`master_authorized_cidrs` 白名单）、通用节点池 Spot（生产可关），ClickHouse 通过 Internal LoadBalancer 暴露给同 VPC 的 Dataflow worker，NetworkPolicy 仅放行 `10.0.0.0/8` 与集群内组件。
- **Dataproc Serverless 网络**：当前 [orchestration.tf](../../../infra/orchestration.tf) 与 [submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) 未显式指定 `networkUri` / `subnetworkUri`，Dataproc Serverless 会使用项目默认网络（默认子网通常已启用 Private Google Access）。若企业基线删除了默认网络或启用 VPC Service Controls，需要在 Batch 的 `environmentConfig.execution` 中补充网络参数，并确认子网具备访问 Google API 的路径。

### 5.6 失败域分析

| 失败域 | 典型故障 | 影响 | 现有缓解/恢复 |
| --- | --- | --- | --- |
| GCS 单区域（与 `REGION` 同区） | 区域级故障、桶误删对象 | 读写同时中断；bronze 与 Iceberg 都不可用 | 桶版本化保留 3 个非当前版本；`force_destroy=false` 防误删；必要时从跨区备份恢复（仓库未配置双区域，建议生产评估） |
| Lakehouse REST Catalog | 控制面不可用、配额受限、权限误配 | Spark 无法 `loadTable`/提交，批处理与维护失败 | Scheduler 重试 + 手动 `make batch-run`；Job 幂等可重跑；IAM 变更走 PR |
| Dataproc Serverless | 区域容量不足、配额、镜像/jar 版本不匹配 | 当日批处理延迟，silver 数据滞后 | 工作流失败可见；修复后重跑；`lookback` 覆盖延迟期间数据 |
| Cloud Scheduler / Workflows | 触发失败、参数错误 | 当日任务未触发 | Scheduler `retry_config`（重试 1 次，最长 300s）；主机监控/日志；手动触发 |
| Dataflow 流式作业 | worker 失败、ClickHouse 不可写、积压 | bronze 延迟（Pub/Sub 保留 7 天）+ ClickHouse 延迟 | Beam 重试、at-least-once；ClickHouse `ReplacingMergeTree`；DLQ；重新部署不丢消息 |
| 批处理逻辑缺陷 | 错误 schema、错误 lookback、错误 MERGE 条件 | 数据错误写入 silver | 表快照可时间旅行确认，回滚或从 bronze 重算（第 7.4、7.6 节） |
| ClickHouse | Pod 故障、Keeper 不可用 | 实时查询中断；不影响湖存储 | 多副本 + PDB（生产 overlay）；可从 bronze 回灌 |

```mermaid
flowchart TD
    A["故障发生"] --> B{"影响的是哪一层？"}
    B -->|"流式写入"| C["Pub/Sub 7 天保留<br/>检查 Dataflow 与 DLQ"]
    B -->|"批处理/维护"| D["检查 Workflow 执行与 Dataproc 日志"]
    B -->|"Iceberg 数据错误"| E["时间旅行确认 → 回滚或从 bronze 重算"]
    B -->|"GCS 对象误删"| F["从对象历史版本复制回当前版本"]
    B -->|"服务层"| G["ClickHouse 副本恢复/从 bronze 回灌"]
```

### 5.7 成本模型

| 成本项 | 计费方式 | 本仓库中的驱动因素 | 优化杠杆 |
| --- | --- | --- | --- |
| GCS 存储 | 按存储级别 × GB·月 | bronze（降冷后便宜）、lakehouse 元数据与数据、版本化非当前版本（保留 3 个） | 生命周期降冷、及时 `expire_snapshots` 释放旧数据文件、压缩减少小文件元数据、合理保留非当前版本数 |
| GCS 操作 | Class A（写、列目录等）/ Class B（读） | 查询读取的文件数与频次、`LIST` 次数、小文件数量、快照与元数据文件数量 | 压缩增大文件、减少 manifest/元数据文件、规划裁剪、避免无过滤全表扫描 |
| Dataproc Serverless | 按 DCU·小时（按秒计费、最低 1 分钟）+ shuffle 存储 | 每日批处理扫描的 lookback 文件量；每周压缩读写的文件量；MERGE 重写量 | 合理 lookback、批内去重减少写放大、`target-file-size-bytes`/`min-input-files` 平衡压缩成本与收益、避免 `SELECT *` 与无谓全表 `count()` |
| Dataflow | worker 小时（常驻流式）+ 磁盘 | `STREAM_MAX_WORKERS`（默认 2）、worker 机型 | 按吞吐调整、必要时更新作业参数 |
| ClickHouse on GKE | 节点（Spot 通用池 + 专用 ClickHouse 节点池）、PVC | 副本数/分片数、90 天 TTL | 生产按需扩副本；非生产单副本；Internal LB 改为 ClusterIP 可省 LB 费用 |
| 网络 | 跨区/跨地域流量 | 桶位置=`REGION`，Dataproc/Dataflow 也运行在同区 | 保持同区部署；避免跨区读取 |

> 具体单价随区域与时间变化，请以 Google Cloud 官方价格页为准（附录 C）。实践中建议按"查询扫描字节数 + 小文件数量 + 快照/元数据对象数"三项建立月度趋势看板。

### 5.8 Terraform / Workflows / Scheduler 如何串起来

**Terraform**（[orchestration.tf](../../../infra/orchestration.tf) 摘要）：

```hcl
locals {
  catalog_warehouse = "bl://projects/${var.project_id}/catalogs/${var.catalog_id}"
  batch_properties = {
    "spark.jars.packages"                                          = "${var.iceberg_spark_runtime},${var.iceberg_gcp_bundle}"
    "spark.sql.extensions"                                         = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "spark.sql.defaultCatalog"                                     = var.catalog_id
    "spark.sql.catalog.${var.catalog_id}"                          = "org.apache.iceberg.spark.SparkCatalog"
    "spark.sql.catalog.${var.catalog_id}.type"                     = "rest"
    "spark.sql.catalog.${var.catalog_id}.uri"                      = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
    "spark.sql.catalog.${var.catalog_id}.warehouse"                = local.catalog_warehouse
    "spark.sql.catalog.${var.catalog_id}.io-impl"                  = "org.apache.iceberg.gcp.gcs.GCSFileIO"
    "spark.sql.catalog.${var.catalog_id}.header.x-goog-user-project" = var.project_id
  }
}

resource "google_cloud_scheduler_job" "daily_batch" {
  name      = "${local.name_prefix}-daily-batch"
  schedule  = var.batch_schedule          # 默认 "15 2 * * *"（UTC 每日 02:15）
  time_zone = "Etc/UTC"
  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/projects/${var.project_id}/locations/${var.region}/workflows/${google_workflows_workflow.spark_batch.name}/executions"
    body        = base64encode(jsonencode({ argument = local.batch_workflow_args }))
    oauth_token { service_account_email = google_scheduler.email }
  }
  retry_config { retry_count = 1; max_retry_duration = "300s" }
}
```

另一个调度资源 `weekly_maintenance` 使用 `var.weekly_maintenance_schedule`（默认 `0 3 * * 0`，UTC 周日 03:00）与 `local.maintenance_workflow_args`。两个调度都指向同一个工作流 `lakehouse-<env>-spark-batch`，靠传入的 JSON 参数区分运行哪个脚本、带什么参数与属性。

**Cloud Workflows**（[submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) 摘要）：

```yaml
main:
  params: [args]
  steps:
    - init:
        assign:
          - project_id: ${args.project_id}
          - batch_args: ${default(args.batch_args, [])}
          - properties: ${default(args.properties, {})}
    - submit_batch:
        call: googleapis.dataproc.v1.projects.locations.batches.create
        args:
          parent: ${"projects/" + project_id + "/locations/" + args.region}
          body:
            pysparkBatch:
              mainPythonFileUri: ${args.main_python_file_uri}
              args: ${batch_args}
            runtimeConfig:
              version: ${args.runtime_version}
              properties: ${properties}
            environmentConfig:
              execution:
                serviceAccount: ${args.runtime_service_account}
        result: operation
    - poll_operation:
        call: googleapis.dataproc.v1.projects.locations.operations.get
        args:
          name: ${operation.name}
        result: op
    - is_done:
        switch:
          - condition: ${default(op.done, false)}
            next: check_error
        next: wait
    - wait:
        call: sys.sleep
        args:
          seconds: 30
        next: poll_operation
    - check_error:
        switch:
          - condition: ${default(op.error, null) != null}
            raise: ${op.error}
        next: succeeded
    - succeeded:
        return: ${"Dataproc batch finished: " + operation.name}
```

**手动触发**（[Makefile](../../../Makefile)）：`make batch-run` / `make maintenance-run` 会组装与 Terraform 相同的 JSON 并执行 `gcloud workflows run lakehouse-<env>-spark-batch --data='...'`。

```mermaid
gantt
    title Lakehouse 周期任务示例（UTC 时间轴）
    dateFormat YYYY-MM-DD HH:mm
    axisFormat %H:%M
    section 每日入湖 02:15
    bronze_to_iceberg  :a1, 2026-12-20 02:15, 45m
    section 每周维护 周日 03:00
    rewrite_data_files :b1, 2026-12-20 03:00, 30m
    expire_snapshots   :b2, after b1, 15m
    section 常驻流式
    Dataflow streaming :c1, 2026-12-20 00:00, 24h
```

### 5.9 升级兼容矩阵

| 组件 | 仓库当前值 | 位置 | 兼容约束 |
| --- | --- | --- | --- |
| Dataproc Serverless runtime | `2.3`（对应 Spark 4.0 / Scala 2.13） | [variables.tf](../../../infra/variables.tf) `dataproc_runtime_version`；[orchestration.tf](../../../infra/orchestration.tf)；[Makefile](../../../Makefile) `runtime_version` | runtime 决定 Spark/Scala 版本 |
| Iceberg Spark runtime jar | `org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1` | [variables.tf](../../../infra/variables.tf) `iceberg_spark_runtime`；[Makefile](../../../Makefile) `WORKFLOW_PROPERTIES` | 必须与 Spark 主版本（`4.0`）和 Scala 版本（`2.13`）匹配 |
| Iceberg GCP bundle | `org.apache.iceberg:iceberg-gcp-bundle:1.10.1` | [variables.tf](../../../infra/variables.tf) `iceberg_gcp_bundle`；[Makefile](../../../Makefile) | 必须与 spark runtime 同一 Iceberg 版本 |
| 表格式版本 | `format-version=2` | [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) DDL | 只能升级不能降级；需集群、catalog 与所有读引擎支持 |
| Dataflow 依赖 | `apache-beam[gcp]==2.78.0`、`clickhouse-connect==1.14.0` | `pipelines/streaming/requirements.txt` | 精确锁版本 + CI `pip-audit` |
| ClickHouse / Keeper 镜像 | `clickhouse/clickhouse-server:26.3`（tag + digest） | `charts/clickhouse/values.yaml` | `make pin-images` 锁定 digest |

升级流程（参考 [security.md](../../../docs/security.md) §2.3 与 [README.md](../../../README.md)）：**成对修改** runtime 版本与 Iceberg jar 坐标（Terraform 变量 + Makefile 两处），先在 dev 执行 `make tf-plan/tf-apply` → 手动 `make maintenance-run`/`make batch-run` 验证 → 再推广。绝不能只改一处，否则会出现 Spark 与 Iceberg 版本不匹配的运行期错误。

### 5.10 本章实验（精简版，完整版见 Lab 1）

```bash
# 检查 catalog、桶布局与已发布的批处理脚本（bootstrap 幂等，可重复执行）
make bootstrap
gcloud storage ls "gs://${BUCKET}/"
gcloud storage ls "gs://${BUCKET}/pipelines/"
```

**预期观察**：`make bootstrap` 输出 `[1/4]` ~ `[4/4]` 步骤；catalog 已存在时打印 `catalog already exists, skipping`；桶根目录下可见 `bronze/`、`deadletter/`、`lakehouse/`、`pipelines/`、`temp/` 前缀；`pipelines/` 下有 `bronze_to_iceberg.py` 与 `iceberg_maintenance.py`。

### 本章小结与自测题

**小结**：GCS 存放不可变对象，Lakehouse REST Catalog 保存并协调表元数据，Dataproc Serverless 以 `lakehouse-batch` SA 运行批处理，Scheduler → Workflows 负责定时提交与轮询；网络走私有 VPC + Private Google Access；成本主要来自 GCS 存储/请求与 Dataproc DCU；runtime、Spark 与 Iceberg jar 必须配对升级。

1. 为什么 `lakehouse-batch` 既需要 `roles/biglake.editor`，又需要桶的 `roles/storage.objectAdmin`？
2. `x-goog-user-project` 请求头的作用是什么？缺失时可能发生什么？
3. 每日入湖和每周维护为什么能复用同一个 Cloud Workflows？靠什么区分任务？
4. 如果升级到 Dataproc runtime 3.0（对应更新 Spark 版本），需要同步修改哪些位置？
5. 哪些因素会导致 GCS 请求费用（Class A/B）上升？如何通过 Iceberg 维护降低？

---

## 第 6 章 性能调优

> 难度：L3 生产实战 ｜ 实验：表健康巡检与压缩前后对比（对应第 10 章 Lab 3 / Lab 4）

### 6.1 用元数据表做表健康巡检

调优前先度量。以下 SQL 都可以通过 Lab 3 的 `run_sql.py` 在 Dataproc Serverless 上执行（也可在具备 Iceberg 依赖的任何 Spark 会话中执行）。

```sql
-- 1) 文件数量、平均大小与行数（识别小文件与分区倾斜）
SELECT partition,
       count(*) AS file_count,
       sum(record_count) AS rows,
       round(avg(file_size_in_bytes) / 1048576, 2) AS avg_mb,
       round(max(file_size_in_bytes) / 1048576, 2) AS max_mb
FROM lakehouse.silver.events.files
GROUP BY partition
ORDER BY file_count DESC
LIMIT 20;

-- 2) 数据文件 / 删除文件构成（content: 0=data, 1=position delete, 2=equality delete）
SELECT content, count(*) AS files, sum(record_count) AS records
FROM lakehouse.silver.events.files
GROUP BY content;

-- 3) 最近的快照与写入量（summary 是 map<string,string>）
SELECT snapshot_id, parent_id, operation, committed_at,
       summary['added-records'] AS added_records,
       summary['total-records'] AS total_records,
       summary['total-data-files'] AS total_data_files
FROM lakehouse.silver.events.snapshots
ORDER BY committed_at DESC
LIMIT 10;

-- 4) 元数据文件数量（定位元数据膨胀）
SELECT count(*) AS metadata_versions,
       min(timestamp) AS first_commit,
       max(timestamp) AS last_commit
FROM lakehouse.silver.events.metadata_log_entries;

-- 5) manifest 数量（规划开销）
SELECT count(*) AS manifest_count,
       sum(added_data_files_count) AS added_files,
       sum(existing_data_files_count) AS existing_files
FROM lakehouse.silver.events.manifests;
```

| 指标 | 健康参考 | 异常处理 |
| --- | --- | --- |
| 单分区文件数 | 个位数到几十，平均大小接近 `target-file-size-bytes`（128MB） | 低于目标 50% 且文件数 > `min-input-files`（5）→ 执行压缩 |
| 删除文件数量 | COW 表应接近 0 | 出现大量 delete 文件 → 检查是否启用了 MOR，安排重写 |
| 快照数量 / 元数据版本数 | 由保留策略约束（7 天/最近 5 个） | 持续增长 → 检查维护任务是否失败 |
| manifest 数量 | 相对于文件数不宜过大（每个 manifest 条目过多或文件过多都不好） | 文件很多 → 先压缩；manifest 碎片多 → `rewrite_manifests` |

### 6.2 压缩：`rewrite_data_files` 调优

```sql
CALL lakehouse.system.rewrite_data_files(
    table => 'silver.events',
    strategy => 'binpack',
    options => map(
        'min-input-files', '5',
        'target-file-size-bytes', '134217728',
        'partial-progress.enabled', 'true',
        'max-concurrent-file-group-rewrites', '4'
    )
);
```

| 选项 | 默认/仓库值 | 调优建议 |
| --- | --- | --- |
| `strategy` | `binpack`（默认） | 先 binpack 收敛文件大小；若过滤常命中排序列且读多，可评估 `sort`（需 `sort_order` 参数，代价是额外排序开销） |
| `min-input-files` | 仓库 `5` | 调小更容易触发重写（适合文件极碎）；调大避免重写收益低的小组 |
| `target-file-size-bytes` | 仓库 `134217728`（Iceberg 默认 512MB） | 与查询模式、分区大小匹配：分区数据量远小于目标时不必追求大文件；128–512MB 是常见区间 |
| `max-file-group-size-bytes` | 默认 100GB | 单个文件组过大易 OOM/长尾，可调小让并行更均衡 |
| `partial-progress.enabled` | 仓库 `true` | 长任务应保持开启，按 `partial-progress.max-commits`（默认 10）分批提交，失败可保留已完成部分 |
| `max-concurrent-file-group-rewrites` | 仓库 `4` | Dataproc 资源有限或出现 OOM 时调低；资源充足时调高以缩短窗口，但会增加提交冲突面 |
| `rewrite-job-order` | 默认 `none` | 数据倾斜时可用 `bytes-desc` 先处理大分区/大文件组 |
| `where` | 未设置 | 大表按分区/日期分批维护：`where => 'ts >= TIMESTAMP ...'`（与维护时间窗配合） |
| `delete-file-threshold` | 默认 `2147483647`（即不重写带 delete 的数据文件） | MOR 表需物化删除时设为 `1` 或较小阈值（见第 8.3 节 PII 删除、MOR 治理） |

```mermaid
flowchart TD
    A["巡检 files 与 manifests 元数据表"] --> B{"单分区平均文件大小 < 目标 50% 且文件数 > 5？"}
    B -->|"是"| C["执行 rewrite_data_files binpack"]
    B -->|"否"| D["跳过合并，仅记录趋势"]
    C --> E["复查 files 数量与 snapshot summary"]
    A --> F{"存在 content=1 或 2 的 delete 文件？"}
    F -->|"是"| G["评估 MOR 治理：rewrite_data_files 设置 delete-file-threshold 或改回 COW"]
    A --> H{"snapshots / metadata_log_entries / manifests 增长过快？"}
    H -->|"是"| I["expire_snapshots + rewrite_manifests + remove_orphan_files"]
```

### 6.3 快照过期与孤儿文件清理

- **`expire_snapshots`**（仓库每周执行）：移除早于 `older_than`（7 天）且不在 `retain_last`（5 个）保护范围内的旧快照，删除仅被这些快照独占引用的数据文件、delete 文件、manifest、manifest list。被分支/标签引用的快照不会过期，`main` 分支永不过期。
- **旧 `metadata.json` 文件**：每次提交都会新增一个 `metadata.json`。可在表属性中开启 `write.metadata.delete-after-commit.enabled=true` 并配合 `write.metadata.previous-versions-max`（默认 100）在提交后删除更早的元数据文件；仓库目前未设置这两项，元数据文件数量会随提交数线性增长（通过 `metadata_log_entries` 观察），规模变大后可评估开启。
- **`remove_orphan_files`**：清理位于表目录中、但**不被当前元数据或任何有效快照引用**的孤立文件（如失败作业遗留的数据文件、旧元数据文件）。默认只清理早于 3 天（`older_than` 默认 3 天）的文件，避免误删正在写入的文件；建议先用 `dry_run => true` 检查清单：

```sql
CALL lakehouse.system.remove_orphan_files(
    table => 'silver.events',
    older_than => TIMESTAMPADD(DAY, -3, current_timestamp()),
    dry_run => true
);
```

仓库维护脚本**未调用** `remove_orphan_files`（它只做压缩与过期快照）；若确认失败重试频繁导致孤立文件累积，可在维护流程中追加该步骤（需确认 REST Catalog 支持对应存储过程）。

### 6.4 分区与排序调优

| 日增量规模 | 建议分区粒度 | 说明 |
| --- | --- | --- |
| < 1GB 且查询不按天 | 不分区或按月 | 避免分区内只有几个小文件 |
| 1–50GB | `days(ts)`（本仓库方案） | 查询按源列 `ts` 过滤即可自动裁剪 |
| > 50GB 或查询常按小时过滤 | `hours(ts)` + 可能配合 `bucket` | 注意控制分区数量，避免元数据爆炸 |
| 高基数等值过滤（如 `event_id`） | `bucket(N, event_id)` 或排序规则 | 桶数需与数据量匹配，N 过大同样产生小文件 |

**避免过度分区**的判断：目标分区数据量应至少是目标文件大小的数倍（例如几百 MB 到 GB 级）。分区太小会导致：文件数暴增 → manifest 变大 → 规划变慢 → 小文件合并成本上升 → GCS 请求费上涨。

**排序规则**：若主要查询是某个列的等值/范围过滤（例如 `event_type`、`ts`），可在压缩时使用 `strategy => 'sort'` 并指定 `sort_order`（由于排序是全局/分区内重排，成本高于 binpack，应先做 binpack 再评估）；也可通过 Spark 的 `ALTER TABLE ... WRITE ORDERED BY` 固化排序顺序（需 Iceberg SQL 扩展）。

### 6.5 查询与扫描调优

```mermaid
mindmap
  root((查询慢))
    扫描量过大
      缺少源列过滤条件
      分区粒度过粗
      小文件太多
      未触发列统计裁剪
    规划阶段慢
      manifest 数量过多
      元数据文件持续膨胀
      未利用 catalog 缓存
    计算阶段慢
      JOIN 键需要大 shuffle
      数据倾斜
      SELECT 星号读多余列
      重复计算未缓存
```

| 方向 | 做法 | 依据 |
| --- | --- | --- |
| 分区裁剪 | 过滤条件始终写在源列（如 `ts`），而不是 `days(ts)`；避免对源列套函数（如 `date(ts) = ...`）导致无法投影 | 隐藏分区的 inclusive projection |
| 列裁剪与文件级裁剪 | 只选需要的列；利用 `event_type` 等列的 min/max 统计；必要时把常用过滤列设为 `full` 统计 | Parquet 列式读取 + manifest 列统计 |
| Manifest 规划 | 控制文件数与 manifest 数；必要时 `rewrite_manifests` 合并小 manifest；观察 `.manifests` | 规划只读元数据，manifest 越少越快 |
| Catalog 缓存 | REST Catalog 客户端默认缓存表元数据（基于 ETag/`If-None-Match`，服务器不支持时自动退化）；短时间多次访问同一表可复用 | 减少重复 `loadTable` |
| JOIN 策略 | 维表小则广播（`spark.sql.autoBroadcastJoinThreshold`，默认 10MB）；大表按关联键等值连接；必要时调整 join hint | 减少 shuffle |
| AQE | Spark 4.0 默认开启 `spark.sql.adaptive.enabled`，运行期合并小分区、处理倾斜 join；保持默认，并通过 `spark.sql.shuffle.partitions` 起点配合 AQE 调整 | Spark 官方性能调优文档 |
| 倾斜 | 检查关联键分布（如热门 `event_id`）；AQE 倾斜 join 可缓解；数据本身严重倾斜时应改造业务键或两阶段聚合 | 避免长尾任务 |
| 缓存 | 同一 DataFrame 被多次复用且体积可控时 `cache()`/`CACHE TABLE`；不要缓存超大表或一次性 DataFrame | 以内存换重复计算 |
| MERGE 成本 | 目标表扫描规模取决于 `ON` 条件与统计；`event_id` 等值关联通常是全表参与的 hash join/shuffle，表越大越贵；控制批处理窗口与批内去重，避免频繁小批量 MERGE | 第 4.4 节 |

> `bronze_to_iceberg.py` 末尾的 `spark.table(args.table).count()` 是一次真实的表扫描，仅用于打印总行数。数据量到 TB 级后建议改为打印本次 MERGE 的 snapshot summary（或直接去掉），避免每天的批处理为一行日志付出全表扫描成本。

### 6.6 写入调优（Spark 与 Dataproc 侧）

- **写分布**：分区表写入时 Iceberg 支持 `write.distribution-mode`（`none` / `hash` / `range`），用于控制写入前是否 shuffle 以让同一分区的数据聚集到相同任务；仓库未显式设置，小批量 MERGE 时开销可接受，大表 MERGE 出现大量小文件时可评估 `hash`/`range`。
- **压缩与 row group**：`write.parquet.compression-codec=zstd`（仓库）；`write.parquet.row-group-size-bytes` 默认 128MB，控制 Parquet row group 大小与文件内跳过粒度，一般无需修改。
- **Dataproc Serverless 资源**：Serverless 采用动态资源分配，可通过提交属性调整 `spark.dynamicAllocation.minExecutors` / `spark.dynamicAllocation.maxExecutors`、`spark.executor.cores`、`spark.executor.memory` 等（允许的键以对应 runtime 文档为准）；维护作业若出现 driver OOM，优先调低并发重写文件组数量或缩小文件组，其次再提高 driver 内存。
- **驱动端列举**：`list_recent_parquet` 在 driver 上对 bronze 目录做一次 `listStatus`，并在 driver 上过滤文件名；当前 60s 窗口、单 shard 的文件量级完全可接受。若未来把窗口调到秒级或增加分片，应考虑改为按前缀+GCS API 分页列举或引入 bronze 清单表。
- **Streaming 写入**：`ingest.py` 暴露 `--bronze_window_seconds`（默认 60）与 `--bronze_num_shards`（默认 1），增大窗口/减少分片能减少 bronze 文件数，但会增加批处理延迟与单文件大小；仓库默认值已与每周维护搭配。

### 6.7 监控表健康（巡检清单）

| 频率 | 检查项 | 命令/SQL | 阈值与动作 |
| --- | --- | --- | --- |
| 每日 | 批处理与维护是否成功 | `gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location=$REGION --limit=5` | 有 FAILED → 按第 7.9 节 Runbook |
| 每日 | 最新快照写入量与行数 | `.snapshots` 最近 10 条 | 行数突增/突降 → 检查上游与 lookback |
| 每周 | 文件数与平均文件大小 | `.files` 聚合查询 | 平均 < 目标 50% 且文件数 > 5 → 压缩 |
| 每周 | delete 文件 | `.files` 按 `content` 分组 | COW 表出现大量 delete 文件 → 检查 MOR 配置 |
| 每周 | 元数据与 manifest 数量 | `.metadata_log_entries`、`.manifests` | 持续增长 → 检查过期策略或开启元数据清理属性 |
| 每月 | GCS 容量与对象数 | Cloud Monitoring / `gcloud storage du`（或控制台） | 对比成本趋势，评估保留天数与降冷效果 |
| 每月 | 压缩收益 | 压缩前后 `.files` 与 `.snapshots` 对比 | 调整 `min-input-files`、`target-file-size-bytes`、调度周期 |

### 6.8 本章实验（精简版，完整版见 Lab 3 / Lab 4）

```bash
# 记录维护前的文件数（用 Lab 3 的 run_sql.py 执行 .files 聚合查询）
# 执行仓库自带维护作业
make maintenance-run

# 查看维护作业输出（工作流日志 / Dataproc batch 日志）
gcloud dataproc batches list --region="$REGION" --limit=5
# 再次执行 .files 查询对比
```

**预期观察**：`rewrite_data_files` 输出重写文件数/字节数；`expire_snapshots` 输出删除的文件与快照计数；压缩后文件数下降、平均文件大小上升，快照数被限制在 `retain_last=5` 或 `retain_days=7` 所决定的范围内。

### 本章小结与自测题

**小结**：先用元数据表度量（文件数、大小、delete 文件、快照、manifest），再对症调优：`rewrite_data_files` 控制文件布局，`expire_snapshots`/`remove_orphan_files`/元数据清理属性控制元数据与存储，查询侧靠分区裁剪、列统计、JOIN/AQE/缓存；避免过度分区与无谓的全表扫描。

1. 某分区有 800 个小文件、平均 2MB，仓库的维护脚本会重写吗？哪些参数决定重写行为与产物大小？
2. `partial-progress.enabled=true` 与 `max-concurrent-file-group-rewrites=4` 分别影响什么？
3. 为什么查询 `WHERE date(ts) = '2026-12-20'` 可能无法充分裁剪？应该怎么写？
4. `remove_orphan_files` 默认只删除 3 天前的文件，为什么不能设成 0 天？
5. COW 表如果莫名出现大量 delete 文件，应该先排查什么配置？

---

## 第 7 章 生产运维

> 难度：L3–L4 ｜ 实验：回填、回滚与故障演练（对应第 10 章 Lab 5 / Lab 7 / Lab 8）

### 7.1 调度与运行编排

| 任务 | 触发 | 时间（UTC） | 执行内容 | 失败处理 |
| --- | --- | --- | --- | --- |
| 每日入湖 | Cloud Scheduler `${name_prefix}-daily-batch` | 默认 `15 2 * * *`（`batch_schedule`） | Workflow 提交 `bronze_to_iceberg.py` | Scheduler 重试 1 次（最长 300s）；修复后 `make batch-run` |
| 每周维护 | Cloud Scheduler `${name_prefix}-iceberg-maintenance` | 默认 `0 3 * * 0`（`weekly_maintenance_schedule`） | Workflow 提交 `iceberg_maintenance.py` | 同上，`make maintenance-run` |
| 流式常驻 | `make stream-deploy` 提交 Dataflow | 7×24 | Pub/Sub → bronze + ClickHouse | 重新提交不丢消息（Pub/Sub 保留 7 天） |

运维命令（摘自 [operations.md](../../../docs/operations.md)）：

```bash
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=5
gcloud workflows executions describe <EXECUTION_ID> \
  --workflow="lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION"
gcloud dataproc batches list --region="$REGION" --limit=10
gcloud dataproc batches describe <BATCH_ID> --region="$REGION"
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50
```

### 7.2 Lookback 与去重策略

| 参数 | 仓库默认 | 收益 | 风险/成本 |
| --- | --- | --- | --- |
| `batch_lookback_hours` | `24` | 容忍上游延迟与一次失败重跑 | 调大 → 每次扫描更多 bronze 文件；调小 → 迟到文件可能漏批 |
| 批内去重 | `dedupe_batch` | 减少 MERGE 写放大 | 同 `event_id` 同 `ts` 多条记录时取哪条不确定 |
| 跨批幂等 | `MERGE` + `source.ts >= target.ts` | 重叠窗口重跑安全、乱序不回退 | `>=` 在 ts 相等时仍重写文件（写放大） |

**迟到数据与漏批判断**：批处理按文件**修改时间**（`getModificationTime`）判断是否在 lookback 内，而不是事件时间。因此：

- Dataflow 什么时候把事件写成文件，文件的修改时间就是什么时候；事件时间再旧也会被读到（例如 `make smoke` 里的测试事件 `ts=1734652800123` 是 2024-12-20，但文件是刚写的，仍会入湖）；
- 若连续多天批处理失败，超过 lookback 窗口的旧文件不会被下一次正常批处理读到——必须显式增大 `--lookback-hours` 做回填（第 7.4 节 / Lab 7）；
- `end_ms = now + 5 分钟` 给集群间时钟偏差留余量，避免"文件刚写完但因时钟略快被排除"。

**建议**：把 lookback 设为"调度周期 + 最大可接受延迟 + 一次失败重试窗口"的合并值。例如每日调度、允许上游延迟 3 小时、允许一次失败等次日重跑 → 至少 48 小时更稳妥；但代价是每次多读一天 bronze 文件。仓库默认 24 小时配合每日人工可及时响应的前提；生产需按实际延迟分布与 SLA 调整。

### 7.3 并发与提交冲突

- 同一时刻只有一个每日批处理与一个维护任务（Scheduler 保证）；但**手动 `make batch-run` 可能与定时任务重叠**，周日 03:00 维护也可能与 02:15 开始的批处理重叠。
- 并发结果：Iceberg 乐观并发 + 重试让绝大多数冲突自动消解；`partial-progress` 让维护任务分批提交，降低冲突概率。
- 若冲突重试耗尽导致作业失败：修复方式通常只是重跑（MERGE 幂等；压缩重跑也只是多做一次合并）。不要并发启动多个大范围压缩/过期任务。
- 架构层面的并发控制：**流式只写 bronze，不入 Iceberg**，从根本上消除了每秒级写入与批处理提交的竞争；如果未来引入第二个写入 Iceberg 的引擎（如 Flink CDC），需要显式设计分区隔离或依赖提交重试，并在第 9.7 节的多引擎权衡中登记。

### 7.4 回填与从 Bronze 重放

原则（[operations.md](../../../docs/operations.md) §3）：**bronze 原始 Parquet 与 Iceberg 表是事实源，ClickHouse 是派生层**。

**场景 A：日常补跑（窗口内）**

```bash
# 直接重跑，幂等；lookback 覆盖到需要补的时间范围
make batch-run
```

**场景 B：漏批超过 lookback（需要更大窗口）**

`make batch-run` 固定传 `--lookback-hours=24`（见 [Makefile](../../../Makefile) `BATCH_ARGS`）。要增大窗口，需通过 Workflows 传入自定义 JSON（与 Terraform 的 `local.batch_workflow_args` 结构一致）：

```bash
# backfill.json（示例：回看 168 小时）
cat > /tmp/backfill.json <<'EOF'
{
  "project_id": "your-gcp-project-id",
  "region": "asia-east1",
  "runtime_version": "2.3",
  "runtime_service_account": "lakehouse-batch@your-gcp-project-id.iam.gserviceaccount.com",
  "main_python_file_uri": "gs://your-gcp-project-id-lakehouse-dev/pipelines/bronze_to_iceberg.py",
  "batch_args": [
    "--catalog=lakehouse",
    "--warehouse=bl://projects/your-gcp-project-id/catalogs/lakehouse",
    "--project=your-gcp-project-id",
    "--bronze-path=gs://your-gcp-project-id-lakehouse-dev/bronze/events",
    "--table=lakehouse.silver.events",
    "--lookback-hours=168"
  ],
  "properties": {
    "spark.jars.packages": "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1",
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.defaultCatalog": "lakehouse",
    "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lakehouse.type": "rest",
    "spark.sql.catalog.lakehouse.uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
    "spark.sql.catalog.lakehouse.warehouse": "bl://projects/your-gcp-project-id/catalogs/lakehouse",
    "spark.sql.catalog.lakehouse.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
    "spark.sql.catalog.lakehouse.header.x-goog-user-project": "your-gcp-project-id"
  }
}
EOF

gcloud workflows run "lakehouse-${ENVIRONMENT}-spark-batch" \
  --location="$REGION" --project="$PROJECT_ID" \
  --data="$(cat /tmp/backfill.json)"
```

> 提示：文件名、桶名与项目 ID 必须替换为实际值；更稳妥的做法是在仓库里基于 [Makefile](../../../Makefile) 的 `BATCH_WORKFLOW_DATA` 变量改写 lookback 后运行，避免手工 JSON 拼错。

**场景 C：从 bronze 全量重建**：脚本按"文件修改时间"而非分区过滤回看，回看时间越长扫描的文件越多。超长窗口（数月）回填时建议：

1. 先确认 bronze 生命周期（30 天后转 Nearline、90 天后转 Coldline）带来的读取成本与延迟；
2. 评估把回填拆成多个较小窗口分批执行（例如每周一个 168h 窗口按顺序跑），降低单次资源与失败影响；
3. 如需彻底重建而不影响线上表，可让 `--table` 指向新表（例如 `lakehouse.silver.events_rebuild`）回填完成后切换下游，或验证 catalog 是否支持重命名后再替换；[README.md](../../../README.md) 已提示首次部署需验证 catalog 对相关操作/存储过程的支持。

**ClickHouse 回灌**：可按 [operations.md](../../../docs/operations.md) §3 的思路，用 Dataflow 有界读取 bronze 或 ClickHouse `s3` 表函数（GCS S3 互操作 HMAC）批量导入。

### 7.5 快照过期策略

仓库配置：`--retain-days=7`、`--retain-last-snapshots=5`（对应 [variables.tf](../../../infra/variables.tf) `iceberg_retain_days` / `iceberg_retain_last_snapshots`）。

| 需求 | 影响 | 建议 |
| --- | --- | --- |
| 支持 7 天内任意时间旅行/回滚 | 过期窗口 ≥ 7 天 | 与业务确认 RPO/回滚 SLA；关键时间点用 **tag** 固定（被 tag 引用的快照不会被过期清理） |
| 控制存储与元数据成本 | 窗口越大，旧数据文件与元数据保留越多 | 仅保留必要天数；压缩与过期在同一次维护中完成 |
| 避免影响长作业与读端 | 过期可能删除旧快照独占文件 | 过期窗口应明显长于最长查询/作业时长；`expire_snapshots` 不会删除仍被有效快照引用的文件 |
| 审计/追责 | 历史状态可查 | 若需要长期保留特定版本，使用 `create_tag`/`CREATE TAG` 固化快照，而不是无限延长 `retain-days` |

### 7.6 灾难恢复

| 层 | 位置 | 保护手段 | 恢复方式 |
| --- | --- | --- | --- |
| bronze 原始事件 | `gs://<bucket>/bronze/events/` | GCS 版本化（保留 3 个非当前版本）+ 生命周期降冷 | 从对象历史版本恢复（`gcloud storage objects list --versions`，再 `gcloud storage cp` 指定 generation） |
| Iceberg silver | `gs://<bucket>/lakehouse/` + Lakehouse REST Catalog | 快照 + `expire_snapshots`（保留 7 天/最近 5 个） | 时间旅行确认 → `rollback_to_snapshot` 或从 bronze 重跑（第 7.4 节） |
| ClickHouse 热数据 | StatefulSet 独立 PVC | 生产多副本 + PDB；90 天 TTL | 副本自动补齐；或从 bronze 重放/`s3` 导入 |
| 元数据条目丢失 | Catalog 中的表名映射 | 底层 `metadata.json` 仍在 GCS | 若 catalog 支持 `register_table` 存储过程，可用最新有效 `metadata.json` 重新登记；否则重建表并从 bronze 回填 |

**GCS 对象误删恢复示例**：

```bash
# 列出一个对象的历史版本（含 generation 与非当前标记）
gcloud storage objects list --versions "gs://${BUCKET}/bronze/events/" | head -20

# 将指定 generation 复制回当前对象
gcloud storage cp \
  "gs://${BUCKET}/bronze/events/<file>.parquet#<GENERATION>" \
  "gs://${BUCKET}/bronze/events/<file>.parquet"
```

注意：版本化只保留最近 3 个非当前版本（`num_newer_versions=3` 的 `ARCHIVED` 删除规则），如果同一对象被多次覆盖，较早的版本会被生命周期清理。

**Iceberg 误删/写坏恢复流程**：

1. 在 `.snapshots` / `.history` 中找到误操作之前的 `snapshot_id`；
2. 用 `VERSION AS OF <snapshot_id>` 查询确认数据正确；
3. 执行 `CALL lakehouse.system.rollback_to_snapshot(table => 'silver.events', snapshot_id => <snapshot_id>)`（若存储过程不可用，导出后覆盖写回，或从 bronze 重算）；
4. 若误操作已超出保留窗口，无法回滚到被过期的快照，只能从 bronze 重跑（需增大 lookback 或分批回填）。

建议在首次上线真实环境前做一次**恢复演练**：模拟误 `DELETE`、模拟快照过期后回滚失败、模拟 GCS 对象版本恢复，记录实际耗时（RTO）与数据正确性。

### 7.7 升级与发布

- **批处理代码**：`make publish-batch`（或 `make bootstrap`）把最新 `pipelines/batch/*.py` 发布到 `gs://<bucket>/pipelines/`；下一次调度或手动触发即生效。代码应与 Terraform/配置变更一起走 PR 评审。
- **Terraform**：`make tf-plan` 审阅 → `make tf-apply`；生产开启 `deletion_protection=true` 与远端 state。
- **流式作业**：兼容变更 `make stream-update`；不兼容变更 drain 后 `make stream-deploy`（Pub/Sub 保留 7 天期间不丢）。
- **Iceberg 依赖升级**：成对修改 `dataproc_runtime_version` 与 `iceberg_spark_runtime`（以及 Makefile 中 `WORKFLOW_PROPERTIES` 的坐标），先 dev 验证 `batch-run` 与 `maintenance-run`（见 5.9）。
- **Helm/ClickHouse**：`make pin-images` → 扫描 → `helm upgrade`；回滚 `helm rollback clickhouse -n lakehouse`。

### 7.8 可观测性

| 观测对象 | 数据源 | 关注点 |
| --- | --- | --- |
| Workflows 执行 | `gcloud workflows executions list/describe`、Cloud Logging | 失败/超时/参数错误 |
| Dataproc batches | `gcloud dataproc batches list/describe`、driver 日志 | 退出码、Python 异常、Spark 日志中的 `[bronze-to-iceberg]`/`[maintenance]` 行 |
| Lakehouse Catalog / GCS 错误 | Cloud Logging（4xx/403/409/5xx） | 权限、配额、提交冲突 |
| 表健康 | `.snapshots`/`.files`/`.metadata_log_entries`/`.manifests` | 见 6.7 巡检清单 |
| GCS 桶 | Cloud Monitoring（对象数、字节数、请求数） | 小文件增长、存储成本、异常 LIST |
| 流式链路 | Cloud Monitoring 已配置的 DLQ 与订阅积压告警（[monitoring.tf](../../../infra/monitoring.tf)）、Dataflow 指标 | DLQ 消息、System Lag、worker 数 |
| 批处理结果趋势 | 建议把 `[bronze-to-iceberg]` 日志行的 `lookback files` 与 `total rows` 导出到日志指标 | 行数骤变、文件数异常 |

现有 Cloud Monitoring 告警只覆盖 DLQ 与订阅积压；上表其余项需按生产要求补建日志指标/看板。

### 7.9 常见故障 Runbook

| # | 症状 | 可能原因 | 排查与处置 |
| --- | --- | --- | --- |
| 1 | 批处理/Maintenance 启动即失败：`ClassNotFoundException`/`NoClassDefFoundError`（Iceberg/Spark 类）或 Spark 版本不兼容 | runtime 与 Iceberg jar 版本不匹配；手工提交漏传属性 | 核对 `variables.tf`、`Makefile` 的 jar 坐标与 runtime（4.0_2.13 ↔ runtime 2.3）；手工提交时确认 `--properties` 含 `spark.jars.packages`、`spark.sql.extensions` 与全部 catalog 属性；重跑 |
| 2 | REST Catalog 返回 401/403、`Permission denied` | `lakehouse-batch` 缺 `roles/biglake.editor`；缺桶 `objectAdmin`；未开启 `header.x-goog-user-project`；vended credentials 头缺失/不支持 | 对照 5.4 检查 IAM 与属性；查看 `gcloud logging read` 中具体拒绝信息；补权限或补 `header.X-Iceberg-Access-Delegation` 后重跑 |
| 3 | 维护作业非零退出，日志提示存储过程不支持/未找到 | REST Catalog 暂不支持 `rewrite_data_files` 或 `expire_snapshots` | 按 [operations.md](../../../docs/operations.md) §7.5：拆分步骤，仅执行受支持的过程；或评估升级 catalog/引擎版本，必要时以 Spark 作业方式分批压缩 |
| 4 | `MERGE` 提交失败：冲突/重试耗尽 | 与维护或其他手动作业并发；基准快照被过期 | 等待其他任务结束后重跑（幂等）；避免 overlapping 手动任务；必要时把维护时间错开、调整保留窗口长于最长作业；确认 `commit.retry` 参数 |
| 5 | Driver 日志 `lookback files: 0`，但上游确有事件 | Dataflow 作业未运行/积压；`--bronze-path` 错误；lookback 太小；文件未落盘 | 检查 Dataflow 作业与订阅积压；`gcloud storage ls gs://$BUCKET/bronze/events/` 确认文件与修改时间；用 `make smoke` 验证链路；必要时增大 lookback |
| 6 | 时间旅行报错找不到快照/文件 | 快照已被 `expire_snapshots` 清理 | 查 `.snapshots` 可用快照；从 bronze 重算；必要时用 tag 固定关键快照并延长保留策略 |
| 7 | 维护作业 OOM/耗时极长 | 文件组过大、并发重写过高、单分区数据倾斜 | 降低 `max-concurrent-file-group-rewrites`、减小 `max-file-group-size-bytes`、用 `where` 分批；提高 driver/executor 内存（Serverless 属性） |
| 8 | 查询规划很慢、扫描文件很多 | 小文件过多、manifest 过多、缺少源列过滤 | 执行压缩与 `rewrite_manifests`；检查查询是否按源列过滤；查看 `.partitions`/`.files` 是否有倾斜 |
| 9 | 新加列后批处理分析失败 | `INSERT *`/`UPDATE SET *` 与源视图列不匹配 | 同步更新 `bronze_to_iceberg.py` 的 `dedupe_batch` 投影（补可空列），`make publish-batch` 后重跑；或先回退 Schema 变更 |
| 10 | GCS 读取 404 | 对象被手动删除或版本/路径不一致 | 从 GCS 版本恢复或从 bronze 回填；核对桶名/环境变量 |

### 7.10 本章实验（精简版）

- 回填：按 7.4 场景 B 构造 `backfill.json`，把 `--lookback-hours` 调为 168，对比 driver 日志中 `lookback files` 与 `total rows`；
- 回滚：按第 4.7 节步骤，回到上一个快照并用 `.history` 观察 `is_current_ancestor` 变化（完整步骤见 Lab 5）；
- 故障演练：故意用错误的 jar 版本提交作业，观察报错并按 Runbook #1 修复（完整步骤见 Lab 8）。

### 本章小结与自测题

**小结**：调度由 Scheduler → Workflows → Dataproc 构成；lookback 基于文件修改时间，漏批需增大窗口回填；乐观并发让重叠任务大多可重试成功；快照保留策略决定时间旅行窗口；bronze + GCS 版本化 + Iceberg 快照构成三层恢复能力；故障排查围绕版本匹配、IAM、catalog 能力、并发与资源五类根因展开。

1. 为什么"漏批超过 24 小时后直接 `make batch-run`"无法补齐数据？如何补齐？
2. 快照保留 7 天与最近 5 个，当某天写入极其频繁（一天 20 个快照）时，实际可回滚的时间窗口由什么决定？
3. GCS 版本化生命周期"只保留 3 个非当前版本"对误删恢复意味着什么？
4. 维护作业在周日 03:00 与每日批处理重叠时，可能发生什么？如何降低冲突？

---

## 第 8 章 安全与治理

> 难度：L4 专家 ｜ 实验：IAM 边界核对与删除模式验证（对应第 10 章 Lab 8）

### 8.1 最小权限 IAM 与信任链

仓库为每个组件建立独立服务账号，不授予 `roles/owner`/`roles/editor`，运行时无静态密钥（[security.md](../../../docs/security.md) §5）。调度与提交的信任链如下：

```mermaid
flowchart LR
    CS["Cloud Scheduler<br/>lakehouse-scheduler"] -->|"roles/workflows.invoker<br/>+ serviceAccountUser"| WF["Cloud Workflows<br/>lakehouse-orchestrator"]
    WF -->|"roles/dataproc.editor<br/>+ serviceAccountUser on batch SA"| DP["Dataproc Serverless<br/>runtime SA: lakehouse-batch"]
    DP -->|"roles/biglake.editor"| CAT["Lakehouse REST Catalog"]
    DP -->|"bucket objectAdmin"| GCS[("GCS bucket")]
    CAT -->|"vended credentials"| GCS
    DF["Dataflow<br/>lakehouse-streaming"] -->|"bucket objectAdmin<br/>+ Secret Accessor"| GCS
    CH["ClickHouse Pod<br/>lakehouse-clickhouse via WI"] -->|"bucket objectViewer"| GCS
```

治理要点：

- **提交者与运行者分离**：Scheduler 只能调用 Workflows；Workflows 用 `roles/dataproc.editor` 提交作业，并通过 `iam.serviceAccountUser` 以 `lakehouse-batch` 身份运行；`lakehouse-batch` 只拥有 `dataproc.worker`、`biglake.editor` 与桶 `objectAdmin`。
- **数据面权限最小化**：ClickHouse 只有桶只读权限；Dataflow 只读写入账号 Secret；唯一能读 Secret 的是 `lakehouse-streaming` 且仅限写入账号 Secret。
- **最小权限不等于够用就止**：给 Gatekeeper 的权限要精确到"提交 + actAs"，不要为了方便把 `lakehouse-batch` 的 SA 直接给人工使用。

### 8.2 Vended Credentials 与 End-User Credentials

| 维度 | vended-credentials（本仓库） | end-user credentials（对照） |
| --- | --- | --- |
| 凭证来源 | Catalog 在 `loadTable` 响应中下发短期、表范围的 `storage-credentials`，由调用者 GCS 权限降级（downscope）而来 | 客户端使用调用者自身身份直接访问 GCS，Catalog 不下发凭证 |
| 访问控制点 | Catalog 成为统一入口，可按表/范围细化；客户端不必持有长期桶凭证 | 访问控制完全依赖调用者在 GCS 上的 IAM，Catalog 仅管元数据 |
| 客户端要求 | 需要支持凭证下发与刷新（`GCSFileIO` + `iceberg-gcp-bundle`）；请求携带 `X-Iceberg-Access-Delegation: vended-credentials` 头；长期作业需刷新凭证 | 引擎/客户端需自带 GCS 认证（ADC/Workload Identity），配置简单 |
| 权限前提 | 调用者同时需要 `roles/biglake.editor` 与足够的桶权限 | 调用者需要桶对象读/写权限（直接生效，无降级） |
| 适用场景 | 多租户、希望 Catalog 统一收口、临时作业跨存储访问 | 受信分析环境、客户端不支持凭证下发、调试排障 |

运维注意事项：

- 凭证过期后长时间运行的作业需要刷新：REST 协议定义了表级凭证端点（`GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials`），具体是否/如何刷新以客户端与 catalog 配置为准；不要把 vended credentials 写入日志或包含在错误消息中传播。
- 若需要缩小某个批处理作业的访问范围，不要给整个项目加权限，而是通过独立 SA + 桶级/前缀级 IAM 条件，或让 catalog 侧只暴露该表所在范围。
- 仓库创建 catalog 时已指定 `--credential-mode vended-credentials`；不要随意改为其他模式，否则 5.4 的信任链与 IAM 矩阵需要重新评估。

### 8.3 PII / GDPR 删除模式

**关键认知**：`DELETE FROM`、`UPDATE`、`MERGE` 在 Iceberg 中产生的是**新快照**，旧快照及其文件在保留期内仍可能存在；在 Merge-on-Read 下删除可能只是写入了 delete 文件，原始 Parquet 中的敏感行仍然在磁盘上。因此"合规物理删除"不是一条 SQL，而是一套组合操作。

```mermaid
sequenceDiagram
    autonumber
    participant O as 运维/合规作业
    participant SP as Spark on Dataproc
    participant ICE as Iceberg 表与快照
    participant GCS as GCS 对象与旧版本
    O->>SP: DELETE FROM lakehouse.silver.events WHERE ...
    SP->>ICE: 新快照（COW 重写文件或 MOR 写 delete 文件）
    O->>SP: 物化删除：COW 已重写，MOR 用 rewrite_data_files 且 delete-file-threshold=1
    SP->>ICE: 旧数据文件不再被当前快照引用
    O->>SP: expire_snapshots 移除旧快照与独占文件
    SP->>GCS: 删除不可达数据/元数据对象
    O->>SP: remove_orphan_files 清理遗留孤儿文件
    O->>GCS: 按保留策略清理包含原始 payload 的对象旧版本与 bronze 原始文件
```

针对本仓库的完整删除清单：

| 位置 | 是否包含敏感数据 | 处理方式 |
| --- | --- | --- |
| `lakehouse.silver.events`（Iceberg） | 是（`payload` 为原始 JSON 字符串；其他列也可能含 PII） | `DELETE FROM` 后执行物化 + `expire_snapshots` + `remove_orphan_files`；COW 下 MERGE/DELETE 直接重写受影响文件，仍须过期快照 |
| Iceberg 的历史快照与旧元数据 | 是 | `expire_snapshots` 清理；若存在 tag/branch 指向含数据的旧快照需先删除引用 |
| GCS 对象旧版本 | 是（版本化开启，保留 3 个非当前版本） | 版本化使被覆盖/删除的数据文件仍存在于旧版本；需按对象版本清理或设置更短保留（仓库当前保留 3 个非当前版本） |
| `bronze/events/` 原始 Parquet | 是（`payload` 原样落盘） | bronze 是仅追加的不可变原始数据，逐行删除需重写对象或按生命周期策略整体过期；合规场景应在 data contract 层避免敏感字段入湖，或对 bronze 采用更短保留/单独加密密钥 |
| `deadletter/events/` JSONL | 可能（记录了解析失败原文） | 按保留策略清理；避免把含敏感字段的原文写入死信 |
| ClickHouse `lakehouse.events` | 是（派生副本，90 天 TTL） | 执行 `ALTER TABLE ... DELETE WHERE ...`（mutation）或等待 TTL；注意 `ReplacingMergeTree` 合并前旧版本可能仍在 part 中 |
| Secret Manager / 日志 | 通常不含业务 PII，但注意错误日志可能打印原始消息 | 审查日志字段脱敏与日志保留期 |

**删除 SQL 示例**：

```sql
-- 1) 删除指定事件（主键级删除，适合"被遗忘权"单条请求）
DELETE FROM lakehouse.silver.events WHERE event_id = 'e-123';

-- 2) 若表为 Merge-on-Read，需物化 delete 文件（写出不含已删除行的新数据文件）
CALL lakehouse.system.rewrite_data_files(
    table => 'silver.events',
    options => map('min-input-files', '1', 'delete-file-threshold', '1')
);

-- 3) 清理旧快照与不再被引用的文件（会缩短时间旅行窗口，按合规要求评估）
CALL lakehouse.system.expire_snapshots(
    table => 'silver.events',
    older_than => TIMESTAMPADD(DAY, -1, current_timestamp()),
    retain_last => 1
);

-- 4) 清理孤立文件（先 dry_run 确认）
CALL lakehouse.system.remove_orphan_files(table => 'silver.events', dry_run => true);
```

> 合规删除会大幅缩短时间旅行窗口并增加运维成本：建议把"常规数据删除"（业务上可接受逻辑/近实时生效）与"法定物理删除"（需要走专项流程、审批、记录审计）分开，前者用普通 DELETE + 周期过期，后者用独立 runbook。

### 8.4 审计

- **控制面与数据面审计**：Cloud Audit Logs 的 Admin Activity 默认开启；GCS Data Access、BigQuery/Lakehouse Data Access 日志默认可能未开启，需按合规要求显式开启并配置 Log Sink 长期留存（[security.md](../../../docs/security.md) §6）。
- **Iceberg 数据版本审计**：`.snapshots` 的 `summary`（如 `spark.app.id`、`added-records`、`total-records`）、`.history`（`is_current_ancestor`）、`.metadata_log_entries` 可回答"数据何时以何种操作变化"；操作者身份需结合 Cloud Logging / Dataproc 作业记录关联。
- **变更审计**：Terraform、Helm、批处理脚本的变更应全部走 PR + CI（单测、`pip-audit`、`terraform fmt/validate`、`helm lint`）；IAM 与网络变更需 Code Owner 评审。
- **最小披露**：排查问题时避免把完整 `payload` 或原始事件写入工单、截图或日志；`gcloud logging read` 的结果同样受日志访问权限控制。

### 8.5 CMEK、VPC Service Controls 扩展

| 能力 | 现状 | 落地要点 |
| --- | --- | --- |
| **CMEK** | 未默认开启（[security.md](../../../docs/security.md) §6 预留） | 为 GCS 桶、Secret Manager、GKE 节点盘、ClickHouse PVC（StorageClass）配置 Cloud KMS 密钥；为 GCS/Compute 服务代理授予 `roles/cloudkms.cryptoKeyEncrypterDecrypter`；轮换与禁用密钥需演练恢复 |
| **VPC Service Controls** | 未默认开启 | 把 GCS、Lakehouse/BigLake、Pub/Sub、Dataflow、Dataproc、Artifact Registry 纳入服务边界；**同时**为 Dataproc Serverless 显式配置边界内的 `networkUri`/`subnetworkUri`（当前使用默认网络，见 5.5），并确认 Private Google Access 与 Dataflow 子网在边界内可达 |
| **Binary Authorization** | 可选（`enable_binary_authorization`） | GKE 镜像签名/证明后才允许部署 |
| **数据访问日志** | 需按合规开启 | GCS Data Access、BigLake/BigQuery Data Access 日志会显著增加日志量，需评估成本与保留期 |
| **网络隔离** | 已具备 | 私有 GKE 节点、私有控制面、Internal LB、NetworkPolicy、Cloud NAT；ClickHouse 当前 VPC 内明文访问，跨 VPC/混合云前需加 TLS 或 PSC |

### 8.6 治理约定

- **命名**：catalog `lakehouse`、命名空间 `silver`、表 `events`；实验/临时数据放在独立命名空间（如 `sandbox`）并设定清理责任人。
- **表属性即契约**：`format-version=2`、`write.format.default=parquet`、`write.parquet.compression-codec=zstd` 写入 DDL 评审；修改需评估兼容性。
- **Schema 变更流程**：DDL 变更、批处理脚本（`dedupe_batch` 投影）、下游（ClickHouse/BI）与数据契约文档同一次评审发布。
- **保留策略**：`iceberg_retain_days`、`iceberg_retain_last_snapshots` 变更需说明对时间旅行、合规删除与成本的影响。
- **列级安全**：Iceberg 本身不做列级权限控制；细粒度访问控制由查询引擎/平台（如 BigQuery row/column access policy、Lakehouse catalog 权限）或视图/脱敏层实现。不要把"表里没有敏感列"当作治理结论——`payload` 是任意 JSON 字符串，敏感数据可能藏在其中。

### 8.7 本章实验（精简版，完整版见 Lab 8）

- 在 `sandbox` 表上执行 `DELETE FROM ... WHERE event_id = ...`，再用 `.files` 与 `.snapshots` 观察旧快照仍在、行数变化；随后执行 `expire_snapshots` 观察 `.snapshots` 收敛。
- 用 `gcloud projects get-iam-policy $PROJECT_ID --flatten="bindings[].members" --filter="bindings.members:lakehouse-"` 核对各 SA 的授权与 5.4 表格一致。

### 本章小结与自测题

**小结**：IaC 化的最小权限 SA 与两级 `serviceAccountUser` 委派构成信任链；vended credentials 让 catalog 成为访问控制点，但要求调用者同时具备 catalog 权限与桶权限；合法/PII 删除需覆盖 Iceberg 快照、GCS 对象版本、bronze 原始数据与 ClickHouse 派生副本；审计需开启数据访问日志并善用 Iceberg 元数据；CMEK/VPC-SC 需要额外网络与密钥配置。

1. 为什么仅执行 `DELETE FROM lakehouse.silver.events WHERE event_id = 'e-123'` 不足以满足"被遗忘权"的物理删除要求？
2. vended credentials 模式下，为什么 `lakehouse-batch` 仍需要桶的 `objectAdmin` 权限？
3. 开启 VPC Service Controls 之前，必须检查本仓库哪一项网络配置隐患？
4. Iceberg 提供了哪些数据版本审计信息？还缺少什么来还原"谁在何时做了什么"？

---

## 第 9 章 专家专题

> 难度：L4 专家 ｜ 实验：REST 协议观察与多引擎验证（对应第 10 章 Lab 3 的 `EXPLAIN` 与 `.manifests` 查询）

### 9.1 REST Catalog 协议：端点与调用流

REST Catalog 的价值在于：**把 catalog 逻辑放到服务端，用统一的 HTTP API 对接任意引擎**。服务端拥有提交逻辑，从而支持服务端冲突解决、多表事务、凭证下发与远程签名；客户端不再自己写 `metadata.json` 并替换指针。连接流程（以 Iceberg Java 客户端为例）：

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端（Spark / RESTCatalog）
    participant S as REST Catalog 服务端
    participant G as 对象存储（GCS）
    C->>S: GET /v1/config?warehouse=...
    S-->>C: defaults / overrides（如 prefix）/ endpoints
    C->>S: GET /v1/{prefix}/namespaces/silver/tables/events<br/>X-Iceberg-Access-Delegation: vended-credentials
    S-->>C: metadata-location + metadata + config（含 storage-credentials）
    C->>G: 读取 metadata.json / manifest list / manifests / data files
    C->>S: POST /v1/{prefix}/namespaces/silver/tables/events（requirements + updates）
    S->>S: 校验 requirements 并应用 updates
    S->>G: 写入新的 metadata.json / manifest 文件
    S-->>C: 200 返回新的 metadata
```

常见端点（完整定义见 REST Catalog OpenAPI）：

| 方法与路径 | 作用 |
| --- | --- |
| `GET /v1/config` | 获取服务端默认配置、强制覆盖（如 `prefix`）与支持的端点列表 |
| `GET /v1/{prefix}/namespaces`、`POST .../namespaces` | 列出/创建命名空间（支持分页） |
| `GET /v1/{prefix}/namespaces/{namespace}` | 读取命名空间属性 |
| `GET /v1/{prefix}/namespaces/{namespace}/tables`、`POST .../tables` | 列出/创建表（`stage-create` 支持暂存） |
| `GET /v1/{prefix}/namespaces/{namespace}/tables/{table}` | `loadTable`：返回元数据位置、元数据与存储配置（含 vended credentials） |
| `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}` | 提交表变更（requirements + updates） |
| `DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}` | 删除表（`purgeRequested` 控制是否清理数据） |
| `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics` | 客户端上报扫描/提交指标 |
| `POST /v1/{prefix}/transactions/commit` | 可选的多表原子提交 |
| `GET .../tables/{table}/credentials` | 获取/刷新表级短期存储凭证（凭证过期时使用） |
| `POST /v1/{prefix}/namespaces/{namespace}/register`、`POST /v1/{prefix}/tables/rename` | 从已有元数据文件登记表、重命名表（能力取决于服务端是否声明支持） |

BigLake/Lakehouse 适配点：端点固定为 `https://biglake.googleapis.com/iceberg/v1/restcatalog`；`warehouse` 取 `bl://projects/<project>/catalogs/<catalog>`；通过 `header.x-goog-user-project` 指定配额项目；凭证模式在创建 catalog 时固定为 `vended-credentials`。客户端可用 `scan-planning-mode=server` 启用服务端扫描规划（需服务端支持），或使用 `If-None-Match`/`ETag` 缓存表元数据减少重复下载。

### 9.2 提交冲突与重试机制

REST 提交的两部分（[REST Catalog Protocol](https://iceberg.apache.org/docs/latest/rest-protocol/)）：

- **requirements**：提交成立的前提，如"当前分支仍指向我读取的 snapshot-id""当前 schema id 未变""table UUID 匹配"；
- **updates**：具体变更，如 `add-snapshot`、`set-snapshot-ref`、`add-schema`、`set-current-schema`、`add-spec`、`set-default-spec`、`set-properties` 等。

服务端逐条校验 requirements：全部成立则应用 updates 并写出新元数据；任一失败则拒绝提交；客户端刷新表元数据（重新 `loadTable`）并**在最新元数据上重放变更**后重试。

```mermaid
sequenceDiagram
    autonumber
    participant A as 写入者 A（每日批处理）
    participant C as REST Catalog
    participant B as 写入者 B（维护压缩）
    B->>C: commit 基于 S1 的快照 S2
    C-->>B: 200 OK，当前快照 = S2
    A->>C: commit 基于 S1 的快照 S1'（requirement: current-snapshot-id = S1）
    C-->>A: 409 Conflict（当前不是 S1）
    A->>C: loadTable，读取 S2 与新元数据
    A->>A: 重新规划/重放 updates（父快照改为 S2）
    A->>C: commit（requirement: current-snapshot-id = S2）
    C-->>A: 200 OK，当前快照 = S3
```

重试相关配置与机制：

- 表属性 `commit.retry.num-retries`（默认 4）、`commit.retry.min-wait-ms`（默认 100）、`commit.retry.max-wait-ms`（默认 60000）、`commit.retry.total-timeout-ms`（默认 30 分钟）控制客户端重试退避；不同引擎可能在引擎侧提供额外配置。
- **幂等重试**：若响应丢失（网络超时）而服务端实际已提交，盲目重试可能重复应用。REST 协议在服务端通过 `idempotency-key-lifetime` 声明支持时，客户端为写请求附加 `Idempotency-Key` 头，重试同一 key 时服务端返回原结果而不是重复应用。
- **减少冲突面**：`rewrite_data_files` 的 `partial-progress.enabled=true` 把压缩拆成多个小提交，缩短单个提交间隔；避免对同一张表并发启动多个压缩/删除；把维护调度与批处理错峰。
- **失败语义**：冲突重试耗尽的作业会失败退出，但由于数据文件已写为不可达的孤立文件而表未被破坏；重跑即可（MERGE 幂等）。失败作业残留的孤立文件可由 `remove_orphan_files` 清理。

### 9.3 Sequence Number 与删除文件的应用顺序

- 每次成功提交分配一个递增的 sequence number，写入新快照；提交重试时序号会重新分配。manifest、数据文件、删除文件**继承其所属快照的序号**（新条目写入 `null`，读取时以 manifest 的序号填充；已有文件写入新 manifest 时固化继承的序号）。
- **position delete**：作用于 sequence number **小于等于**其自身 sequence number 的数据文件（可删除同一提交写入的行）。
- **equality delete**：作用于 sequence number **严格小于**其自身 sequence number 的数据文件（避免误删同一提交中按相同键新插入的行）。
- 读取时，规划器把命中数据文件与适用的 delete 文件配对，按位置/值过滤；delete 文件自身的列统计可用于裁剪（例如 `event_id` 等值 delete 只作用于可能包含该值的文件）。
- 在 `.entries` 元数据表中可以直接看到每条 manifest entry 的 `status`（0=existing、1=added、2=deleted）、`snapshot_id`、`sequence_number`、`file_sequence_number` 与 `readable_metrics`，是排查"某行为什么被删/没删"的利器。

### 9.4 扫描规划内部过程

```mermaid
flowchart TD
    A["loadTable 获取当前快照与 metadata"] --> B["读取快照的 manifest list"]
    B --> C["用每个 manifest 的分区摘要做第一级裁剪"]
    C --> D["并行读取命中的 manifest 文件"]
    D --> E["按文件分区值与状态过滤 entry"]
    E --> F["用列级 min/max/null counts 等做第三级裁剪"]
    F --> G["解析 delete 文件并配对适用数据文件"]
    G --> H["生成 FileScanTask 列表，按 split_offsets 切分"]
    H --> I["Spark 将 FileScanTask 分发给 Executor 读取 Parquet"]
```

- **split_offsets**：写入 Parquet 时记录的 row group 起始偏移量，使一个文件可以被拆成多个并行读取任务（`read.split.open-file-cost`、`read.split.target-size` 等表属性可控制拆分成本与目标大小）。
- **规划并行度**：manifest 文件作为规划阶段的输入被并行处理（Spark 侧由 `read.planning-thread-pool-size` 一类配置控制线程池，取默认值即可；不同版本参数名可能变化，以所用版本文档为准）。
- **服务端扫描规划**：REST 协议支持 `PlanTableScan` 一类接口，由服务端完成规划并把任务分批返回给客户端，客户端负责轮询与取消；适用于元数据很大、希望利用服务端缓存/索引的场景，前提是服务端声明支持（见 9.1）。
- **`EXPLAIN` 验证**：在 Spark 中对查询执行 `EXPLAIN EXTENDED` 可看到 Iceberg 的扫描计划（如 `BatchScan` 节点中的 filter、快照 id、扫描文件统计），是在不真正读数据的前提下确认裁剪效果的方法。

### 9.5 Format v3 亮点

| 能力 | 说明 | 对本仓库的启示 |
| --- | --- | --- |
| 新数据类型 | 纳秒级时间戳（带/不带时区）、`unknown`、`variant`（半结构化）、`geometry`、`geography` | 事件量极大、需要纳秒精度或原生半结构化存储时再评估；当前 `payload` 是 JSON 字符串，`variant` 可减少解析但需引擎支持 |
| 列默认值 | 新增列可声明默认值，读取旧文件时返回默认值 | 缓解"加 `NOT NULL` 列需回填"的痛点；但需 v3 表 + 引擎支持 |
| 多参数变换 | 分区与排序变换可接受多个参数 | 更复杂的分区策略（需引擎支持） |
| 行血缘（Row Lineage） | 追踪行的来源（如行 ID/父行 ID） | 增量物化视图、CDC、审计类场景的价值更大 |
| 二进制 deletion vector | 删除集以紧凑的二进制结构存储（替代/补充 position delete 文件） | MOR 场景元数据与扫描开销更低；仍需引擎与 catalog 支持 |
| 表加密密钥 | 表级加密元数据 | 细粒度加密合规场景 |

升级注意：**格式版本不可降级**；启用 v3 前必须确认 Dataproc runtime/Spark 侧 Iceberg 版本、catalog（是否允许 v3 表、是否支持相关存储过程）、以及所有读取引擎均支持。仓库保持 v2，是"多引擎兼容性优先"的稳妥选择。

### 9.6 维护即服务（Maintenance as a Service）

把维护做成服务意味着：**不是人工连集群跑 SQL，而是有调度、有可观测、有幂等、有冲突控制、有回滚边界的自动化流程**。本仓库已经具备雏形：

| 能力 | 仓库现状 | 演进方向 |
| --- | --- | --- |
| 调度 | Scheduler 每周触发 Workflows | 数据量到 TB 级后缩短为每日或按表分区滚动维护（[operations.md](../../../docs/operations.md) §6） |
| 压缩 | `rewrite_data_files` binpack 128MB、部分提交 | 多表循环、按 `where` 分区切片、MOR 表设置 `delete-file-threshold` |
| 过期 | `expire_snapshots` 7 天/5 个 | 结合 tag 保护关键版本、按表配置不同保留策略、元数据清理属性 |
| 孤儿清理 | 未纳入 | 定期 `remove_orphan_files`（先 `dry_run`） |
| manifest 治理 | 未纳入 | 文件稳定后 `rewrite_manifests` |
| 观测 | driver 日志打印过程输出 | 输出 JSON 指标到 Cloud Logging/Monitoring，告警文件数/压缩失败 |
| 冲突控制 | 错开调度 + `partial-progress` + 幂等重跑 | 表级锁/队列（自建）、维护窗口约定、避免并发维护 |

托管产品可能提供自动压缩、自动过期等优化能力，是否需要替换自建维护流程应以产品最新文档与兼容性为准；在 Iceberg REST Catalog 这一开放接口之上，自建维护流程可以跨引擎、跨托管形态迁移，这是本仓库选择"可审计、可移植的显式维护作业"的原因。

### 9.7 多引擎集成与取舍

```mermaid
flowchart LR
    CAT["Lakehouse REST Catalog<br/>唯一元数据源"]
    subgraph WRITERS["写入与维护"]
        SP["Spark / Dataproc<br/>MERGE + 维护作业"]
        FL["Flink / PyIceberg<br/>可选流式写入"]
    end
    subgraph READERS["查询引擎"]
        BQ["BigQuery<br/>Iceberg 外部表或托管表"]
        TR["Trino / Presto<br/>Iceberg connector"]
        CHQ["ClickHouse<br/>iceberg 表函数"]
    end
    SP --> CAT
    FL --> CAT
    BQ --> CAT
    TR --> CAT
    CAT --> GCS[("GCS lakehouse/")]
    CHQ -.->|"按路径直读元数据与数据文件"| GCS
```

| 引擎 | 读 | 写/维护 | 接入要点 | 取舍 |
| --- | --- | --- | --- | --- |
| Spark（本仓库） | 是（含时间旅行、元数据表、增量读） | 是（MERGE、存储过程、压缩/过期） | REST catalog + `iceberg-spark-runtime` + `iceberg-gcp-bundle` | 功能最完整，是多引擎架构中的"维护主力"；Dataproc Serverless 按需计费 |
| BigQuery | 是 | 取决于表类型（Iceberg 外部表为只读；BigQuery 管理表/由 BigQuery 写入另有约束） | Iceberg 外部表支持 v2 规范（含 merge-on-read），通过 Lakehouse catalog 统一元数据；或者把 Lakehouse catalog 表作为 BigQuery 表使用 | 适合分析与 BI；外部表只读，写与管理仍归 Spark/管理表机制；注意元数据/权限模型差异 |
| Trino / Presto | 是 | Trino 支持写入与部分维护 | Iceberg connector；连接 BigLake metastore REST catalog 时需按 Trino 文档设置 `iceberg.rest-catalog.security=GOOGLE` 一类认证参数 | 交互式低延迟查询强；需要运维集群；版本对 v3/新过程支持有差异 |
| ClickHouse | 是（只读） | 否（表函数只读） | `iceberg`/`icebergS3` 表函数直接读取元数据与 Parquet（GCS 需 S3 互操作 HMAC 或相应存储支持）；新版也演进 catalog 集成，以所用版本为准 | 仓库已有 ClickHouse 服务层，可用表函数做对账/抽样；不适合作为主写入或维护引擎 |
| Flink / PyIceberg | 是 | 是（能力随版本） | Flink 支持 MOR/equality delete；PyIceberg 支持 REST catalog | 流式直写会引入持续提交与 delete 文件，需要更复杂的压缩与冲突治理 |

**多引擎架构原则**：

1. **单一写入/维护归属**：一张表指定唯一"维护引擎"（本仓库是 Spark 批处理），其他引擎尽量只读或写入约定分区，避免并发重写与维护冲突。
2. **格式版本取交集**：表格式版本、类型、删除模式必须被所有需要的引擎支持；启用 v3 前逐引擎确认。
3. **凭证模式逐客户端确认**：vended credentials、`X-Iceberg-Access-Delegation`、`x-goog-user-project` 在不同客户端的配置方式不同；排障时先区分"catalog 元数据访问失败"与"GCS 数据访问失败"。
4. **读端一致性**：所有引擎读取同一 REST Catalog 的同一快照语义；但各引擎缓存与元数据刷新时机不同，跨引擎"刚写完立刻查"可能看到略旧版本（受缓存/快照规划时间影响）。

### 9.8 本章实验（精简版）

- 协议观察：提交一次查询/写入时查看 Cloud Logging 中 `biglake.googleapis.com` 的请求（若已开启数据访问日志）或观察 driver 日志中 REST 请求；用 `.entries` 查询 `sequence_number` 与 `file_sequence_number` 验证 9.3 节规则；
- 多引擎对比：用 ClickHouse `iceberg` 表函数或 BigQuery 外部表读取同一表，对比行数与 Spark 查询结果（环境具备相应配置时）。

### 本章小结与自测题

**小结**：REST Catalog 协议把元数据访问与提交统一为 HTTP API，服务端校验 requirements 并写新元数据，支持凭证下发、幂等重试、服务端扫描规划与表缓存；sequence number 决定 delete 文件的作用范围；v3 引入新类型、默认值、行血缘与 deletion vector；多引擎共享一份表需要统一维护归属、格式版本与凭证策略。

1. `GET /v1/config` 返回的 `overrides` 与 `endpoints` 分别有什么作用？
2. REST 提交中 requirements 与 updates 各是什么？服务端拒绝提交后客户端做了什么？
3. Position delete 与 equality delete 对数据文件 sequence number 的要求为何不同？
4. 服务端扫描规划与客户端扫描规划的区别是什么？启用条件是什么？
5. 如果要在本仓库引入 Flink 实时写 Iceberg，需要额外设计哪些机制？

---

## 第 10 章 综合实验（Labs）

> 全部实验在 **bash / Cloud Shell** 中执行；需要已导出第 0 节的环境变量并完成 `make tf-apply && make bootstrap`。实验会在真实 GCP 资源上运行，请注意成本并在完成后执行"清理"。
>
> 实验使用与仓库 [orchestration.tf](../../../infra/orchestration.tf) 完全相同的 Dataproc runtime 2.3 与 Iceberg 属性。

### 10.0 实验前置：公共变量与提交约定

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ENVIRONMENT=dev
export BUCKET=${PROJECT_ID}-lakehouse-${ENVIRONMENT}
export CATALOG_ID=lakehouse
export RUNTIME_SA="lakehouse-batch@${PROJECT_ID}.iam.gserviceaccount.com"
export WAREHOUSE="bl://projects/${PROJECT_ID}/catalogs/${CATALOG_ID}"
export PROPS="spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1,spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,spark.sql.defaultCatalog=${CATALOG_ID},spark.sql.catalog.${CATALOG_ID}=org.apache.iceberg.spark.SparkCatalog,spark.sql.catalog.${CATALOG_ID}.type=rest,spark.sql.catalog.${CATALOG_ID}.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog,spark.sql.catalog.${CATALOG_ID}.warehouse=${WAREHOUSE},spark.sql.catalog.${CATALOG_ID}.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO,spark.sql.catalog.${CATALOG_ID}.header.x-goog-user-project=${PROJECT_ID}"
export LAB_DIR="$HOME/iceberg-lab"
mkdir -p "$LAB_DIR"
```

提交者身份（执行 `gcloud` 的用户）需要能提交 Dataproc Serverless 批处理并使用 `$RUNTIME_SA`（`roles/dataproc.editor` + 对 `lakehouse-batch` 的 `iam.serviceAccountUser`，开发环境项目 Owner 通常已满足）。

| Lab | 主题 | 主要命令/文件 | 对应章节 |
| --- | --- | --- | --- |
| Lab 1 | 环境与 Catalog 预检 | `make bootstrap`、`gcloud storage ls` | 第 5 章 |
| Lab 2 | bronze → silver 端到端 | `make smoke`、`make batch-run` | 第 1、4 章 |
| Lab 3 | 元数据表巡检（PySpark 脚本） | `run_sql.py` + `gcloud dataproc batches submit pyspark` | 第 2、6 章 |
| Lab 4 | 维护作业：压缩 + 过期快照 | `make maintenance-run` | 第 4、6 章 |
| Lab 5 | 时间旅行与回滚 | `run_sql.py` | 第 4、7 章 |
| Lab 6 | Schema 演化与隐藏分区 | `run_sql.py` | 第 3 章 |
| Lab 7 | 回填（扩大 lookback） | `gcloud workflows run` + 自定义 JSON | 第 7 章 |
| Lab 8 | 故障注入与 Runbook 演练 | `gcloud dataproc batches submit pyspark` | 第 7、8 章 |

---

### Lab 1 环境与 Catalog 预检

**目标**：确认 Terraform 资源、catalog、桶布局与批处理脚本已就绪；理解 `make bootstrap` 的幂等行为。

```bash
# 1) 幂等执行 bootstrap（创建 catalog、确保 ClickHouse 密码版本、发布批处理脚本）
make bootstrap

# 2) 查看桶根布局与脚本
gcloud storage ls "gs://${BUCKET}/"
gcloud storage ls "gs://${BUCKET}/pipelines/"

# 3) 如本机 gcloud 支持，查看 catalog（不支持则先 gcloud components update，或使用 Cloud Console）
gcloud biglake iceberg catalogs list --project="$PROJECT_ID"
```

**预期观察**：

- 第二次执行 `make bootstrap` 时，输出 `catalog already exists, skipping`、`secret already has a version, skipping`，并重新上传两个脚本；
- 桶根目录下出现 `bronze/`、`deadletter/`、`lakehouse/`、`pipelines/`、`temp/`（若已运行过流式作业）；
- `pipelines/` 下有 `bronze_to_iceberg.py` 与 `iceberg_maintenance.py`；
- 若 `gcloud biglake` 子命令不存在，参考 [README.md](../../../README.md) 的"已知限制"：更新 Cloud SDK 后在真实项目验证 catalog 创建/查询命令。

---

### Lab 2 bronze → silver 端到端

**目标**：走通"发事件 → Dataflow 写 bronze → 批处理 MERGE 入 Iceberg"，并验证批处理幂等。

```bash
# 0) 前提：流式作业已运行；如未运行执行 make stream-deploy（需本地安装 streaming requirements）

# 1) 写入一条测试事件（event_id=smoke-1，ts=1734652800123 即 2024-12-20 00:00:00 UTC）
make smoke

# 2) 等待至少 60 秒（bronze 固定窗口），观察 bronze 文件
sleep 70
gcloud storage ls "gs://${BUCKET}/bronze/events/" | head

# 3) 触发每日入湖（首次运行会自动创建 lakehouse.silver 命名空间与 events 表）
make batch-run

# 4) 再运行一次，验证幂等
make batch-run

# 5) 查看执行记录
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=5
gcloud dataproc batches list --region="$REGION" --limit=5
```

**预期观察**：

- 每次 `make batch-run` 的 driver 日志中出现：
  - `[bronze-to-iceberg] lookback files: N`（N ≥ 1）；
  - `[bronze-to-iceberg] merged into lakehouse.silver.events, total rows: M`；
- 第二次运行后 `total rows` 不因重复 `event_id` 而翻倍（`event_id=smoke-1` 只存在一行）；
- 表按 `days(ts)` 分区：`smoke-1` 的 `ts` 为 2024-12-20，因此落在对应日分区，但由于批处理按**文件修改时间**回看，它仍然会被入湖（这是第 7.2 节讨论的行为）；
- 注意：LOOKBACK 只统计 `gs://<bucket>/bronze/events/` 下直接子文件且以 `.parquet` 结尾的文件，文件不存在时日志显示 `lookback files: 0` 后正常退出。

---

### Lab 3 元数据表巡检（PySpark 脚本，Dataproc Serverless 提交）

**目标**：编写并提交一个与仓库作业使用**相同 `--properties`** 的独立 PySpark 脚本，通过元数据表观察快照、文件、manifest、元数据日志。

**① 编写实验辅助脚本 `$LAB_DIR/run_sql.py`**（不属于仓库，仅实验用）：

```python
"""在 Dataproc Serverless 上执行任意 Iceberg SQL 的实验辅助脚本（用法见课程第 10 章）。"""
import argparse

from pyspark.sql import SparkSession


def parse_args():
    parser = argparse.ArgumentParser(description="iceberg lab sql runner")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--rest-uri", default="https://biglake.googleapis.com/iceberg/v1/restcatalog")
    parser.add_argument("--sql", required=True, help="以分号分隔的多条 SQL")
    return parser.parse_args()


def main():
    args = parse_args()
    spark = (
        SparkSession.builder.appName("iceberg-lab-sql")
        .config(f"spark.sql.catalog.{args.catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{args.catalog}.type", "rest")
        .config(f"spark.sql.catalog.{args.catalog}.uri", args.rest_uri)
        .config(f"spark.sql.catalog.{args.catalog}.warehouse", args.warehouse)
        .config(f"spark.sql.catalog.{args.catalog}.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO")
        .config(f"spark.sql.catalog.{args.catalog}.header.x-goog-user-project", args.project)
        .config("spark.sql.defaultCatalog", args.catalog)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        for stmt in [s.strip() for s in args.sql.split(";") if s.strip()]:
            print(f"\n>>> {stmt}", flush=True)
            result = spark.sql(stmt)
            if result.columns:
                result.show(50, truncate=False)
            else:
                result.collect()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
```

**② 上传脚本并定义提交函数**：

```bash
gcloud storage cp "$LAB_DIR/run_sql.py" "gs://${BUCKET}/temp/lab/run_sql.py"

submit_sql() {
  gcloud dataproc batches submit pyspark "gs://${BUCKET}/temp/lab/run_sql.py" \
    --region="$REGION" \
    --version=2.3 \
    --service-account="$RUNTIME_SA" \
    --properties="$PROPS" \
    -- \
    --catalog="$CATALOG_ID" \
    --warehouse="$WAREHOUSE" \
    --project="$PROJECT_ID" \
    --sql="$1"
}
```

**③ 运行巡检 SQL**：

```bash
submit_sql "
SELECT snapshot_id, parent_id, operation, committed_at,
       summary['added-records'] AS added_records,
       summary['total-records'] AS total_records,
       summary['total-data-files'] AS total_data_files
FROM lakehouse.silver.events.snapshots
ORDER BY committed_at;

SELECT partition, count(*) AS files, sum(record_count) AS rows,
       round(avg(file_size_in_bytes) / 1048576, 2) AS avg_mb
FROM lakehouse.silver.events.files
GROUP BY partition ORDER BY files DESC;

SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor
FROM lakehouse.silver.events.history
ORDER BY made_current_at;

SELECT timestamp, file, latest_snapshot_id, latest_sequence_number
FROM lakehouse.silver.events.metadata_log_entries
ORDER BY timestamp;

SELECT count(*) AS manifests FROM lakehouse.silver.events.manifests;

SELECT status, sequence_number, file_sequence_number
FROM lakehouse.silver.events.entries
LIMIT 20
"
```

**预期观察**：

- `snapshots`：Lab 2 的每次 `MERGE` 对应一个快照，`operation = overwrite`，`parent_id` 串成链；`summary` 中包含 `added-records`、`total-records`、`total-data-files`；
- `files`：`content = 0`（数据文件），每个文件带分区值 `{2024-12-20}`（smoke 事件所在日）与记录数；文件平均大小可能很小（只有一条事件），正是后续压缩要解决的场景；
- `history`：当前快照的 `is_current_ancestor = true`；
- `metadata_log_entries`：每次提交一行，记录新的 `metadata.json` 路径与当时的最新快照号/sequence number；
- `entries`：可看到 `status`、`sequence_number`、`file_sequence_number`（用于理解 9.3 节）。

---

### Lab 4 维护作业：压缩小文件 + 过期快照

**目标**：制造多个小文件和多个快照，执行仓库自带维护作业，观察压缩与过期的效果。

```bash
# 1) 多制造几次写入（每次发布唯一 event_id 的事件并等 bronze 落盘后执行批处理）
for i in 1 2 3; do
  gcloud pubsub topics publish "lakehouse-${ENVIRONMENT}-events-raw" --project="$PROJECT_ID" \
    --message="{\"event_id\":\"lab4-${i}\",\"event_type\":\"page_view\",\"ts\":1734740000000,\"source\":\"lab\",\"payload\":{\"page\":\"/p${i}\"}}"
done
sleep 70
make batch-run

# 2) 维护前巡检：文件数、快照数
submit_sql "SELECT count(*) AS files, round(avg(file_size_in_bytes)/1048576, 3) AS avg_mb FROM lakehouse.silver.events.files; SELECT count(*) AS snapshots FROM lakehouse.silver.events.snapshots;"

# 3) 运行仓库维护作业（rewrite_data_files + expire_snapshots）
make maintenance-run

# 4) 维护后巡检
submit_sql "SELECT count(*) AS files, round(avg(file_size_in_bytes)/1048576, 3) AS avg_mb FROM lakehouse.silver.events.files; SELECT count(*) AS snapshots FROM lakehouse.silver.events.snapshots; SELECT snapshot_id, operation, committed_at FROM lakehouse.silver.events.snapshots ORDER BY committed_at;"
```

**预期观察**：

- `maintenance-run` 的 driver 日志输出 `[maintenance] rewrite_data_files: [...]` 与 `[maintenance] expire_snapshots: [...]`，包含重写/删除文件计数（如 `rewritten_data_files_count`、`deleted_data_files_count`、`deleted_manifest_files_count` 等，具体字段以当前 Iceberg 版本输出为准）；
- 若小文件数量满足 `min-input-files=5` 且在一个文件组内，压缩后 `files` 数下降、`avg_mb` 上升（目标 128MB，但数据总量很小时单个文件仍远小于 128MB）；
- 由于快照数很少，`expire_snapshots` 在 7 天/最近 5 个范围内可能不会删除任何快照（`retain_last=5` 保护最近 5 个快照）；这是预期行为；
- 若日志报存储过程不支持而失败：记录错误信息，按第 7.9 节 Runbook #3 处理（可先只保留受支持的过程或联系平台确认 catalog 能力）。

---

### Lab 5 时间旅行与回滚

**目标**：理解快照隔离、时间旅行查询与回滚对 `.history` 的影响。

```bash
# 1) 查看当前快照，记下最新的 snapshot_id（记为 NEW_ID）
submit_sql "SELECT snapshot_id, parent_id, operation, committed_at FROM lakehouse.silver.events.snapshots ORDER BY committed_at;"

# 2) 用同一 event_id 写入一条新载荷，生成新快照（smoke-1 的 ts 变大）
gcloud pubsub topics publish "lakehouse-${ENVIRONMENT}-events-raw" --project="$PROJECT_ID" \
  --message='{"event_id":"smoke-1","event_type":"smoke","ts":1734825600123,"source":"lab","payload":{"ok":"updated"}}'
sleep 70
make batch-run

# 3) 查看最新快照（记为 LATEST_ID）和当前数据
submit_sql "SELECT snapshot_id, parent_id, operation, summary['added-records'] AS added, summary['total-records'] AS total FROM lakehouse.silver.events.snapshots ORDER BY committed_at; SELECT event_id, payload FROM lakehouse.silver.events WHERE event_id = 'smoke-1';"

# 4) 时间旅行到回滚前的旧快照（替换 <OLD_ID> 为上一步后台链中较早的快照号）
submit_sql "SELECT event_id, payload FROM lakehouse.silver.events VERSION AS OF <OLD_ID> WHERE event_id = 'smoke-1';"

# 5) 回滚到旧快照（确认 catalog 支持该存储过程）
submit_sql "CALL lakehouse.system.rollback_to_snapshot(table => 'silver.events', snapshot_id => <OLD_ID>);"

# 6) 验证当前数据与 history
submit_sql "SELECT event_id, payload FROM lakehouse.silver.events WHERE event_id = 'smoke-1'; SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor FROM lakehouse.silver.events.history ORDER BY made_current_at;"
```

**预期观察**：

- 时间旅行查询返回旧载荷 `{"ok":true}`，当前表返回新载荷 `{"ok":"updated"}`；
- 回滚后，当前表再次返回旧载荷；`history` 中被回滚掉的快照 `is_current_ancestor = false`（文档说明回滚会留下两个同父快照，其中一个不是当前祖先）；
- 若 `rollback_to_snapshot` 报不支持：记录 Runbook，改用"从旧快照读出后覆盖写回"或从 bronze 重算恢复；这一点应在真实项目上线前验证。

---

### Lab 6 Schema 演化与隐藏分区

**目标**：在独立实验表上验证 Schema 演化不重写数据、隐藏分区按 `days(ts)` 自动切分。

```bash
# 1) 创建实验表并写入两条不同日期的事件
submit_sql "
CREATE NAMESPACE IF NOT EXISTS lakehouse.sandbox;
CREATE TABLE IF NOT EXISTS lakehouse.sandbox.events_lab (
    event_id STRING NOT NULL,
    event_type STRING NOT NULL,
    ts TIMESTAMP NOT NULL,
    source STRING NOT NULL,
    payload STRING NOT NULL
) USING iceberg PARTITIONED BY (days(ts))
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
INSERT INTO lakehouse.sandbox.events_lab VALUES
  ('lab-1', 'page_view', TIMESTAMP '2026-12-19 10:00:00', 'web', '{\"url\":\"/home\"}'),
  ('lab-2', 'click',     TIMESTAMP '2026-12-20 11:00:00', 'app', '{\"btn\":\"buy\"}');
SELECT event_id, ts FROM lakehouse.sandbox.events_lab;
"

# 2) 加列并写入新数据，再查询旧数据（旧行 device 为 NULL）
submit_sql "
ALTER TABLE lakehouse.sandbox.events_lab ADD COLUMN device STRING;
INSERT INTO lakehouse.sandbox.events_lab VALUES
  ('lab-3', 'click', TIMESTAMP '2026-12-20 12:00:00', 'web', '{\"btn\":\"cart\"}', 'ios');
SELECT event_id, device FROM lakehouse.sandbox.events_lab ORDER BY event_id;
SELECT partition, record_count, file_size_in_bytes FROM lakehouse.sandbox.events_lab.files ORDER BY partition;
SELECT * FROM lakehouse.sandbox.events_lab.partitions;
"

# 3) 演示字段 id 追踪：重命名列（历史文件按新列名读取）
submit_sql "
ALTER TABLE lakehouse.sandbox.events_lab RENAME COLUMN source TO src;
SELECT event_id, src FROM lakehouse.sandbox.events_lab ORDER BY event_id;
"

# 4) 清理实验表
submit_sql "DROP TABLE lakehouse.sandbox.events_lab; DROP NAMESPACE IF EXISTS lakehouse.sandbox CASCADE;"
```

**预期观察**：

- 加列后，**不需要**重写文件即可查询，`lab-1`、`lab-2` 的 `device` 为 `NULL`；
- `files` 中的 `partition` 反映 `days(ts)`：2026-12-19 与 2026-12-20 两个分区，新增的 `lab-3` 与 `lab-2` 在同一天分区；
- `partitions` 元数据表按分区汇总文件数/记录数；
- 重命名 `source` → `src` 后旧数据仍可正确读出（field id 追踪，不依赖列名）；
- 注意：验证 `DROP TABLE` 是否需要 catalog 支持，以及清理后是否残留对象（可用 `remove_orphan_files` 思路检查）。

---

### Lab 7 回填（扩大 lookback）

**目标**：通过自定义 Workflow 参数回填超过默认 24 小时窗口的 bronze 文件。

```bash
# 1) 查看 bronze 文件与修改时间，确定回填窗口起点
gcloud storage ls -l "gs://${BUCKET}/bronze/events/" | head -20

# 2) 生成回填 JSON（示例：回看 168 小时；请替换项目、桶与 SA 为实际值）
cat > "$LAB_DIR/backfill.json" <<EOF
{
  "project_id": "${PROJECT_ID}",
  "region": "${REGION}",
  "runtime_version": "2.3",
  "runtime_service_account": "${RUNTIME_SA}",
  "main_python_file_uri": "gs://${BUCKET}/pipelines/bronze_to_iceberg.py",
  "batch_args": [
    "--catalog=${CATALOG_ID}",
    "--warehouse=${WAREHOUSE}",
    "--project=${PROJECT_ID}",
    "--bronze-path=gs://${BUCKET}/bronze/events",
    "--table=${CATALOG_ID}.silver.events",
    "--lookback-hours=168"
  ],
  "properties": {
    "spark.jars.packages": "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1",
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.defaultCatalog": "${CATALOG_ID}",
    "spark.sql.catalog.${CATALOG_ID}": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.${CATALOG_ID}.type": "rest",
    "spark.sql.catalog.${CATALOG_ID}.uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
    "spark.sql.catalog.${CATALOG_ID}.warehouse": "${WAREHOUSE}",
    "spark.sql.catalog.${CATALOG_ID}.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
    "spark.sql.catalog.${CATALOG_ID}.header.x-goog-user-project": "${PROJECT_ID}"
  }
}
EOF

# 3) 通过工作流执行回填（与 Makefile 的 make batch-run 同一工作流，只是数据不同）
gcloud workflows run "lakehouse-${ENVIRONMENT}-spark-batch" \
  --location="$REGION" --project="$PROJECT_ID" \
  --data="$(cat "$LAB_DIR/backfill.json")"

# 4) 对比回填后的行数与快照
submit_sql "SELECT count(*) AS rows FROM lakehouse.silver.events; SELECT snapshot_id, operation, summary['added-records'] AS added, summary['total-records'] AS total FROM lakehouse.silver.events.snapshots ORDER BY committed_at DESC LIMIT 5;"
```

**预期观察**：

- 回填作业日志中的 `lookback files: N` 大于平时（因为窗口 168 小时覆盖了 bronze/events 下 7 天内修改过的所有文件）；
- 由于 `MERGE` 幂等，`total rows` 不会因重复合并而膨胀；快照数增加一个 `overwrite` 快照；
- 超过 7 天的 bronze 文件可能已被生命周期转为 Nearline（30 天后），读取时间与成本会上升；若回填需覆盖更早数据，请评估数据是否仍存在（90 天后转 Coldline 仍可读但更慢更贵）；
- 注意脚本只列举 `bronze/events/` 单层目录、按修改时间过滤，若 bronze 数据量很大，回填窗口应分批而非一次拉满。

---

### Lab 8 故障注入与 Runbook 演练（含安全边界核对）

**目标**：在可控范围内复现两类典型故障，练习定位与恢复；核对 IAM 最小权限。

**A. 依赖版本不匹配（Runbook #1 演练）**

```bash
# 故意使用与 runtime 2.3（Spark 4.0 / Scala 2.13）不匹配的 Iceberg runtime 坐标
BAD_PROPS="${PROPS/spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1/spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1}"

gcloud dataproc batches submit pyspark "gs://${BUCKET}/temp/lab/run_sql.py" \
  --region="$REGION" --version=2.3 \
  --service-account="$RUNTIME_SA" \
  --properties="$BAD_PROPS" \
  -- \
  --catalog="$CATALOG_ID" --warehouse="$WAREHOUSE" --project="$PROJECT_ID" \
  --sql="SELECT 1"
```

**预期观察**：批处理失败，driver 日志出现类找不到/版本不兼容/Scala 二进制不兼容一类的异常（具体异常文本随 Spark 版本而异）。处置：确认 `variables.tf` 与 `Makefile` 中的 jar 坐标与 `dataproc_runtime_version` 匹配，使用正确 `$PROPS` 重新提交即可成功。

**B. 查询不存在的快照（诊断练习）**

```bash
submit_sql "SELECT count(*) FROM lakehouse.silver.events VERSION AS OF 1;"
```

**预期观察**：报错提示找不到该快照（类似 `Cannot find snapshot with ID 1`）。处置：查询 `.snapshots` 找到有效快照号；若需要的历史快照已被 `expire_snapshots` 清理，只能从 bronze 重算。

**C. 安全边界核对（第 8 章）**

```bash
gcloud projects get-iam-policy "$PROJECT_ID" \
  --flatten="bindings[].members" \
  --filter="bindings.members:lakehouse-" \
  --format="table(bindings.role,bindings.members)" | sort
```

**预期观察**：对照第 5.4 / 8.1 节的矩阵，确认 `lakehouse-batch` 只有 `roles/biglake.editor`、`roles/dataproc.worker` 与桶级 `storage.objectAdmin`，`lakehouse-scheduler` 只有 `workflows.invoker` 与对 orchestrator 的 `serviceAccountUser`，`lakehouse-clickhouse` 仅有桶只读与 Workload Identity 绑定；不存在 `roles/owner`/`roles/editor`。如发现额外权限，记录为整改项。

**（可选）D. 合规删除演练**：在 Lab 6 的 `sandbox` 表上执行 `DELETE FROM ... WHERE event_id = ...`，观察 `.snapshots`/`.files` 变化，再执行 `expire_snapshots`（参数 `retain_last => 1`、`older_than` 为 1 天前）并对比；理解"逻辑删除 → 物化 → 过期 → 清理对象版本"的完整链路（第 8.3 节）。切勿在生产表上随意执行 `expire_snapshots` 缩短窗口。

---

### 10.9 实验清理

```bash
# 查看批处理与流式作业（避免持续计费）
gcloud dataproc batches list --region="$REGION" --limit=10
gcloud dataflow jobs list --region="$REGION" --status=active
# 如不再需要流式作业：
# gcloud dataflow jobs drain <JOB_ID> --region="$REGION"

# 清理实验临时脚本（temp/ 生命周期的 7 天规则也会自动删除）
gcloud storage rm "gs://${BUCKET}/temp/lab/run_sql.py"

# 销毁整个开发环境（数据桶 force_destroy=false，不会被删除）
# make tf-destroy
```

---

### 本章小结

8 个实验覆盖了课程的全部关键路径：预检（Lab 1）→ 端到端入湖与幂等（Lab 2）→ 元数据表观测（Lab 3）→ 维护压缩与过期（Lab 4）→ 时间旅行与回滚（Lab 5）→ Schema 演化与隐藏分区（Lab 6）→ 回填（Lab 7）→ 故障与安全边界（Lab 8）。完成实验后应能独立回答：表当前由哪些文件组成、数据何时以何种方式变化、如何缩短或延长恢复窗口、冲突与失败如何恢复、以及多引擎共享同一张表的边界在哪里。

---

## 附录 A 自测题参考答案

**第 1 章**

1. 目录不是表：没有事务与原子提交（失败留下半成品）、没有并发写控制、没有版本/时间旅行、Schema 与分区演化需要重写、规划依赖低效的 LIST 与小文件（任列三点即可）。
2. 解耦秒级写入与 Iceberg 提交冲突；bronze 可回放/重算；由幂等批处理统一去重与合并，保证正确性。
3. 隐藏分区解决"分区演化困难、查询必须感知分区列"的问题；`days(ts)` 让按天查询只扫相关分区并配合维护控制文件规模。
4. 收益：扫描与成本降低；风险：上游延迟或失败重跑超过窗口时会漏数据，需要增大 lookback 回填。

**第 2 章**

1. `metadata.json` → manifest list → manifest 文件 → 数据/删除文件；manifest list 层可按分区摘要裁剪，manifest 层可按文件分区值与列统计裁剪。
2. 分层索引允许只读命中的部分；顶层保持小而快；单文件过大会成为规划与提交瓶颈。
3. 列用 field id 标识，旧文件缺列按 `NULL` 读；`NOT NULL` 列在 v2 无默认值，不能直接让旧文件满足约束，需可空列 + 回填（或 v3 默认值）。
4. 按 `spec_id` 分组分别投影分区谓词（`days(ts)` / `hours(ts)`），各自裁剪后合并 `FileScanTask`。

**第 3 章**

1. position delete 对 `seq <= 自身 seq` 的数据文件生效；equality delete 只对 `seq < 自身 seq` 的数据文件生效，避免误删同一提交新插入的相同键行。
2. `days(ts)`；`hours(ts)` 会带来约 24 倍分区数，日增量小时每个分区文件很小，文件数与 manifest 膨胀，规划与小文件问题加重。
3. 不会；仓库默认 `write.merge.mode=copy-on-write`，MERGE 重写受影响数据文件。改 MOR：设置 `write.merge.mode`/`write.update.mode`/`write.delete.mode=merge-on-read`。
4. manifest list 仅携带 manifest 级分区摘要（对分区字段裁剪）；`event_type` 非分区列，因此主要依靠 manifest/文件级列统计裁剪。

**第 4 章**

1. 不会；批内去重 + `MERGE ON event_id` 命中已有行，仅在同 `event_id` 上按 `source.ts >= target.ts` 覆盖。
2. 同批重复事件只保留最新一条，降低写放大与不确定性；同 `event_id` 且同 `ts` 的多条不同载荷时结果不确定。
3. 分批提交中间结果，失败保留进度、减少重做；同时缩短单次提交的冲突窗口。
4. 先压缩让旧小文件不再被新快照引用，随后过期即可清理；反过来旧小文件仍被未过期快照引用，需再等一轮。
5. DDL、`dedupe_batch` 投影（补可空新列）、下游消费者（ClickHouse/BI）与数据契约；若为 `NOT NULL` 还需先回填。

**第 5 章**

1. `biglake.editor` 用于 catalog 元数据访问与提交；vended credentials 由调用者对桶的权限降级产生，数据文件读写直接发生在 GCS，所以还需桶 `objectAdmin`。
2. 指定 REST 请求的配额/计费项目；缺失可能被拒绝或计入错误配额。
3. 工作流把脚本 URI、运行时、参数与 Spark 属性全部作为入参，两个调度只需传入不同 JSON。
4. `dataproc_runtime_version`、`iceberg_spark_runtime`、`iceberg_gcp_bundle`，以及 Makefile 中 `WORKFLOW_PROPERTIES` 的 `runtime_version` 与 jar 坐标；并验证 catalog/存储过程兼容。
5. 小文件多、快照/元数据对象多、LIST 频繁、扫描文件多；压缩减少文件、过期清理旧对象、开启元数据清理属性、合理保留与查询裁剪。

**第 6 章**

1. 会触发（800 > 5）；`min-input-files`、`target-file-size-bytes`、`max-file-group-size-bytes`、并发与 partial-progress 决定重写行为与产物；前提是 catalog 支持该过程。
2. partial-progress：分批提交中间结果、减少重做与冲突窗口；`max-concurrent-file-group-rewrites`：并行文件组数量，影响速度、资源与冲突面。
3. 对源列套函数使分区谓词无法投影；应写 `ts >= TIMESTAMP '...' AND ts < TIMESTAMP '...'` 的范围条件。
4. 避免误删在途/尚未提交的文件；0 天会把正在写入的文件当孤儿删除，可能破坏表。
5. 检查表属性是否被设为 merge-on-read（`write.merge.mode`/`write.update.mode`/`write.delete.mode`）或引入了 MOR 写入方。

**第 7 章**

1. lookback 按文件修改时间过滤，超过窗口的旧文件不会被选中；通过 Workflows 传入更大 `--lookback-hours` 的 JSON 回填（或分批回填）。
2. 受"最近 5 个快照"与"7 天"共同约束：最近 5 个即使超过 7 天也保留，但早于 7 天的会被删；一天 20 个快照时最近 5 个只覆盖约 6 小时，实际可回滚窗口约 6 小时。
3. 同一对象覆盖超过 3 次后最早版本被清理；未超过则仍可恢复最近 3 个旧版本，否则只能从 bronze/其他备份重建。
4. 可能发生提交冲突（重试或失败）；通过错峰调度、减少并发、partial-progress 与失败后幂等重跑降低影响。

**第 8 章**

1. `DELETE` 只产生新快照，旧快照与旧文件仍在保留期内；MOR 下表数据文件仍保留原始行（另有 delete 文件）；还需物化删除、过期快照、清理 GCS 旧版本、bronze 原始数据与 ClickHouse 副本。
2. 因为 vended credentials 是从调用者自身对桶的权限降级下发的，调用者本身必须先拥有对应 GCS 访问权限。
3. Dataproc Serverless 当前未显式设置网络，使用项目默认网络；纳入服务边界前需配置边界内网络并确认 Private Google Access。
4. 可查 `.snapshots`（操作类型、summary、spark.app.id）、`.history`（是否当前祖先）、`.metadata_log_entries`（元数据变更）；缺少操作者身份的直接记录，需结合 Cloud Audit Logs / Dataproc 作业记录关联。

**第 9 章**

1. `overrides` 是服务端强制覆盖客户端配置（如 `prefix` 拼入后续路径）；`endpoints` 告知客户端支持哪些端点/功能，客户端据此启用或禁用特性。
2. requirements 是提交成立的前提校验（如当前快照/schema id/UUID）；updates 是元数据变更（如 add-snapshot、set-snapshot-ref）。拒绝后客户端刷新元数据、重放变更再重试。
3. position delete 可以删除同一提交写入的行（`<=`）；equality delete 若允许同提交会误删刚插入的相同键行，故要求 `seq <` 数据文件序号。
4. 客户端规划由客户端读取 manifest list/manifest 生成任务；服务端规划由服务端执行并返回任务，可集中缓存/优化；需服务端声明相关端点并配置扫描规划模式。
5. 需要：Flink 的 catalog/认证与 vended credentials 支持、持续写入产生的 delete 文件与压缩策略、与批处理维护的归属和并发协调、目标格式版本/引擎兼容性，以及可观测与回滚方案。

---

## 附录 B 术语表

| 术语 | 英文 | 释义 |
| --- | --- | --- |
| 表格式 | Table Format | 定义表元数据、快照与文件布局的开放规范（Iceberg） |
| 目录 | Catalog | 管理表名到当前元数据位置的映射，并协调提交 |
| 命名空间 | Namespace | 表的分组（类似数据库） |
| 元数据文件 | metadata.json | 表的顶层元数据：Schema、分区、快照指针、属性 |
| 快照 | Snapshot | 表在某个提交时刻的完整文件集合 |
| 清单列表 | Manifest List | 列出快照引用的 manifest 及分区摘要（Avro） |
| 清单文件 | Manifest File | 记录数据/删除文件的路径、分区、统计与状态（Avro） |
| 数据文件 | Data File | Parquet 等列式数据文件 |
| 删除文件 | Delete File | position delete / equality delete（v2） |
| 序列号 | Sequence Number | 提交级递增序号，决定删除文件作用范围 |
| 隐藏分区 | Hidden Partitioning | 分区由源列变换定义，查询只需过滤源列 |
| 分区规范 | Partition Spec | 分区字段（源列 + 变换）的集合，带 `spec_id` |
| 排序规则 | Sort Order | 数据写入时的排序约定，有助于裁剪 |
| 快照隔离 | Snapshot Isolation | 读者始终看到某个一致快照 |
| 乐观并发 | Optimistic Concurrency | 先写文件后提交元数据，提交时校验冲突并重试 |
| 写时复制 | Copy-on-Write (COW) | 更新/删除时重写受影响数据文件 |
| 读时合并 | Merge-on-Read (MOR) | 更新/删除先追加 delete 文件，读取时合并 |
| 压缩 | Compaction | 通过 `rewrite_data_files` 合并小文件、物化删除 |
| 快照过期 | Snapshot Expiry | 通过 `expire_snapshots` 移除旧快照及独占文件 |
| 孤儿文件 | Orphan File | 未被任何元数据/有效快照引用的残留文件 |
| 凭证下发 | Vended Credentials | Catalog 向客户端下发短期、表范围的存储凭证 |
| 服务账户 | Service Account (SA) | GCP 工作负载身份，本仓库每个组件一个 |
| 私有 Google 访问 | Private Google Access | 私有子网访问 Google API 的路径 |
| 湖泊运行时目录 | Lakehouse Runtime Catalog | Google Cloud 对原 BigLake Metastore 的新命名（REST Catalog 端点不变） |
| 托管 Apache Spark | Managed Service for Apache Spark | Dataproc Serverless 所在产品的新品牌名 |

---

## 附录 C 官方参考资料与仓库文件索引

### C.1 Apache Iceberg

| 主题 | 链接 |
| --- | --- |
| 表规范（v1/v2/v3、sequence number、row-level deletes、乐观并发） | <https://iceberg.apache.org/spec/> |
| REST Catalog API 规范 | <https://iceberg.apache.org/rest-catalog-spec/> |
| REST Catalog 协议（配置发现、提交协议、凭证下发、幂等重试、服务端扫描规划） | <https://iceberg.apache.org/docs/latest/rest-protocol/> |
| REST Catalog OpenAPI YAML | <https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml> |
| Iceberg 文档（与仓库匹配的 1.10.1 版本） | <https://iceberg.apache.org/docs/1.10.1/> |
| Spark 查询（时间旅行、元数据表、增量读） | <https://iceberg.apache.org/docs/1.10.1/spark-queries/> |
| Spark 写入（INSERT/OVERWRITE/MERGE INTO） | <https://iceberg.apache.org/docs/latest/spark-writes/> |
| Spark 存储过程（rewrite_data_files、expire_snapshots、remove_orphan_files、rollback） | <https://iceberg.apache.org/docs/1.10.1/spark-procedures/> |
| Spark 配置 | <https://iceberg.apache.org/docs/latest/spark-configuration/> |
| 分区与隐藏分区 | <https://iceberg.apache.org/docs/1.10.1/partitioning/> |
| Schema 与分区演化 | <https://iceberg.apache.org/docs/1.10.1/evolution/> |
| 可靠性与并发写 | <https://iceberg.apache.org/docs/1.10.1/reliability/> |
| 性能与扫描规划 | <https://iceberg.apache.org/docs/1.10.1/performance/> |
| 版本发布记录 | <https://iceberg.apache.org/releases/> |

### C.2 Google Cloud

| 主题 | 链接 |
| --- | --- |
| Lakehouse 简介 | <https://cloud.google.com/lakehouse/docs/introduction> |
| Lakehouse 工作原理 | <https://cloud.google.com/lakehouse/docs/lakehouse-basics> |
| 关于 Lakehouse runtime catalog（原 BigLake Metastore） | <https://cloud.google.com/lakehouse/docs/about-lakehouse-catalogs> |
| 配置 Iceberg REST Catalog 端点与凭证下发 | <https://cloud.google.com/lakehouse/docs/lakehouse-iceberg-rest-catalog> |
| 使用 Lakehouse catalog 与 BigQuery 表 | <https://cloud.google.com/lakehouse/docs/lakehouse-catalog-tables> |
| Managed Service for Apache Spark（Serverless）概览 | <https://cloud.google.com/managed-spark/docs/serverless-overview> |
| 提交 Spark 批处理（`gcloud dataproc batches submit pyspark`） | <https://cloud.google.com/managed-spark/docs/guides/spark-batch> |
| Serverless runtime 库版本与升级 | <https://cloud.google.com/managed-spark/docs/release-notes/serverless-library-upgrades> |
| Managed Service for Apache Spark tiers（DCU 计费说明） | <https://cloud.google.com/managed-spark/docs/tiers> |
| BigQuery Iceberg 外部表 | <https://cloud.google.com/bigquery/docs/iceberg-external-tables> |
| Cloud Storage 存储类别 | <https://cloud.google.com/storage/docs/storage-classes> |
| Cloud Storage 价格 | <https://cloud.google.com/storage/pricing> |
| 对象版本化 | <https://cloud.google.com/storage/docs/object-versioning> |
| 对象生命周期管理 | <https://cloud.google.com/storage/docs/lifecycle> |
| Cloud Audit Logs | <https://cloud.google.com/logging/docs/audit> |
| VPC Service Controls 概览 | <https://cloud.google.com/vpc-service-controls/docs/overview> |

### C.3 其他引擎

| 主题 | 链接 |
| --- | --- |
| Apache Spark 4.0 文档 | <https://spark.apache.org/docs/4.0.0/> |
| Spark SQL 性能调优（含 AQE） | <https://spark.apache.org/docs/4.0.0/sql-performance-tuning.html> |
| Trino Iceberg connector | <https://trino.io/docs/current/connector/iceberg.html> |
| Trino metastores（含 BigLake metastore 配置） | <https://trino.io/docs/current/object-storage/metastores.html> |
| ClickHouse Iceberg 集成 | <https://clickhouse.com/docs/en/integrations/iceberg> |
| ClickHouse iceberg 表函数参考 | <https://clickhouse.com/docs/reference/functions/table-functions/iceberg> |

### C.4 本仓库文件索引

| 文件 | 用途 | 课程章节 |
| --- | --- | --- |
| [README.md](../../../README.md) | 架构、快速开始、数据契约、已知限制 | 第 1、4、5 章 |
| [docs/operations.md](../../../docs/operations.md) | 运维手册、备份恢复、故障 Playbook、扩容与成本 | 第 5、6、7 章 |
| [docs/security.md](../../../docs/security.md) | CVE 治理、IAM 矩阵、加固与上线清单 | 第 8 章 |
| [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) | bronze Parquet → Iceberg silver 的幂等 MERGE | 第 2、3、4 章 |
| [pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) | 小文件压缩 + 快照过期 | 第 4、6 章 |
| [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py) | Pub/Sub → GCS bronze + ClickHouse 流式作业 | 第 1、5 章 |
| [infra/orchestration.tf](../../../infra/orchestration.tf) | Iceberg Spark 属性、Workflows、Scheduler | 第 4、5 章 |
| [infra/variables.tf](../../../infra/variables.tf) | runtime、Iceberg jar、保留策略、调度时间 | 第 5 章 |
| [infra/iam.tf](../../../infra/iam.tf) | 最小权限服务账号与角色 | 第 5、8 章 |
| [infra/storage.tf](../../../infra/storage.tf) | GCS 桶、版本化、生命周期规则 | 第 5、7 章 |
| [infra/network.tf](../../../infra/network.tf) | VPC、子网、Private Google Access、Cloud NAT | 第 5、8 章 |
| [infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) | 提交 Dataproc 批处理并轮询的通用工作流 | 第 5 章 |
| [scripts/bootstrap.sh](../../../scripts/bootstrap.sh) | 创建 catalog、生成密码、发布脚本 | 第 5、10 章 |
| [Makefile](../../../Makefile) | 全部操作入口与属性拼装 | 第 4、5、10 章 |
| [sql/clickhouse/001_init.sql](../../../sql/clickhouse/001_init.sql) | ClickHouse 服务层 DDL（派生层） | 第 1、8 章 |

---

> **课程结束语**：Iceberg 的复杂性不在 API，而在"用元数据描述表的状态"这一思想：理解 `metadata.json → manifest list → manifest → data/delete files` 这条链，你就能解释几乎所有的行为与故障。建议下一步：在本仓库真实环境跑完第 10 章全部实验，并阅读官方表规范与 REST Catalog 协议原文，把你所在团队的表维护策略与第 6、7、9 章对照成一份自己的 Runbook。
