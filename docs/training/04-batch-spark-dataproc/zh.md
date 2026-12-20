# 第 04 课：批处理层 —— Dataproc Serverless + PySpark + Iceberg + Cloud Workflows 编排

> **课程定位**：本课是「Data Lakehouse on GCP」系列培训的批处理分册，从零基础讲到专家级，围绕仓库 [data-lake-house](../../../README.md) 中真实可运行的 **GCS bronze Parquet → Dataproc Serverless PySpark → BigLake Iceberg REST Catalog → GCS Warehouse** 链路展开。
>
> **技术栈**：Dataproc Serverless runtime `2.3`（Spark 4.0 / Scala 2.13）、Apache Iceberg `1.10.1`（`iceberg-spark-runtime-4.0_2.13` + `iceberg-gcp-bundle`）、BigLake Metastore Iceberg REST Catalog（`https://biglake.googleapis.com/iceberg/v1/restcatalog`）、Cloud Workflows、Cloud Scheduler、Terraform。
>
> **建议课时**：理论 4 小时 + 实验 3 小时 + 进阶 2 小时。阅读顺序建议：§1–§4 打基础 → §5–§7 对照仓库代码 → §8–§9 生产与专家 → §10 动手实验 → §11 自测与速查。
>
> **约定**：文中标注「本仓库实现」的内容均可在仓库代码/配置中直接找到；标注「通用能力」的内容是 Spark / Iceberg / GCP 服务本身提供、但本仓库脚手架尚未启用或未封装的特性，便于读者按需扩展。

---

## 目录

- §0 课程导览与文件地图
- §1 批处理基础与 Lakehouse 批处理架构
- §2 Spark 核心原理
- §3 PySpark 生产级编码
- §4 Dataproc Serverless 深度解析与部署架构
- §5 GCP 编排：Cloud Scheduler + Cloud Workflows + Terraform
- §6 仓库作业逐行精读
- §7 性能调优
- §8 生产运维
- §9 专家专题
- §10 动手实验（7 个）
- §11 自测题与答案、速查表、术语表、官方链接

---

## §0 课程导览与文件地图

### 0.1 你将学到什么

完成本课后，你应当能够：

1. 解释 bronze / silver / gold 分层、幂等、增量、迟到数据、回看窗口（lookback）的关系，并画出批处理数据流与编排时序。
2. 说清 Spark 的 Driver/Executor、Job/Stage/Task、DAG、惰性求值、窄/宽依赖、Shuffle、AQE、Catalyst、Tungsten 与内存模型。
3. 用 PySpark 写出显式 schema、可测试、可重跑、带数据质量门禁的 MERGE 作业。
4. 独立提交并排障 Dataproc Serverless batch：理解 `pysparkBatch`、`runtimeConfig`、`environmentConfig`、服务账号与 IAM、网络、日志、配额、成本模型。
5. 读懂并修改 `infra/workflows/submit_batch.yaml`、`infra/orchestration.tf`、`Makefile` 中的编排参数，手工触发并跟踪一次执行。
6. 逐行解释 `bronze_to_iceberg.py` 与 `iceberg_maintenance.py`，并说明上游 `ingest.py` 的 schema 契约如何约束下游。
7. 对 Iceberg 表做合并小文件、过期快照、元数据巡检、回滚/重算，并用调优清单定位性能瓶颈。
8. 建立失败分类与 Runbook，完成 runtime ↔ Spark ↔ Scala ↔ Iceberg jar 的版本升级矩阵评审。

### 0.2 前置知识

- 基础 SQL（JOIN、GROUP BY、窗口函数）与 Python 3（argparse、异常、with/finally）。
- 了解 GCS、IAM 服务账号、Terraform 基本语法。
- 加分项：读过 [第 03 课 流式层]（若存在）或 [README](../../../README.md) 中「数据契约」与「架构」章节。

### 0.3 本课在整体架构中的位置

仓库的整体数据流包含**热路径**（Pub/Sub → Dataflow → bronze Parquet + ClickHouse）与**批路径**（本课）。批路径的输入是流式层写入的 bronze Parquet，输出是 Iceberg silver 表 `lakehouse.silver.events`；相同的表也可作为后续 gold 层与 ClickHouse 回灌的事实源。参见 [README 架构章节](../../../README.md)。

```mermaid
flowchart LR
    subgraph S1["上游：流式接入"]
        PS["Pub/Sub<br/>events-raw"] --> DF["Dataflow<br/>pipelines/streaming/ingest.py"]
        DF -->|"60s 窗口 Zstd Parquet"| BR[("GCS bronze<br/>gs://bucket/bronze/events/")]
        DF -->|"4s 微批"| CH[("ClickHouse<br/>lakehouse.events")]
        DF -->|"解析失败"| DL[("GCS deadletter<br/>gs://bucket/deadletter/events/")]
    end
    subgraph S2["本课：批处理与维护"]
        SCH["Cloud Scheduler"] --> WF["Cloud Workflows<br/>submit_batch.yaml"]
        WF -->|"batches.create"| DP["Dataproc Serverless<br/>PySpark runtime 2.3"]
        DP -->|"lookback 窗口读取"| BR
        DP -->|"MERGE INTO / CALL 存储过程"| CAT["BigLake Iceberg<br/>REST Catalog"]
    end
    subgraph S3["湖存储"]
        WH[("GCS warehouse<br/>gs://bucket/lakehouse/")]
        ICE["lakehouse.silver.events<br/>Iceberg v2 / days(ts) 分区"]
        CAT --- WH
        ICE --- CAT
    end
    DP -->|"写 data / manifest / metadata"| WH
    ICE -.->|"演进（gold 层 / 回灌）"| CH
```

### 0.4 仓库文件地图

| 文件 | 作用 | 本课章节 |
| --- | --- | --- |
| [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) | 每日增量作业：bronze Parquet → Iceberg silver MERGE | §3、§6 |
| [pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) | 每周维护：`rewrite_data_files` + `expire_snapshots` | §6、§9 |
| [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py) | 上游 bronze 写入方，定义 `EVENTS_SCHEMA` 契约 | §6.4 |
| [infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) | 通用批处理工作流（每日入湖与每周维护复用） | §5 |
| [infra/orchestration.tf](../../../infra/orchestration.tf) | 工作流、两个 Scheduler、`batch_properties` / `batch_args` 装配 | §5.5 |
| [infra/variables.tf](../../../infra/variables.tf) | runtime 版本、Iceberg jar 坐标、调度 cron、回看小时数等变量 | §4.2、§8.5 |
| [infra/iam.tf](../../../infra/iam.tf) | `lakehouse-batch` / `lakehouse-orchestrator` / `lakehouse-scheduler` 最小权限 | §4.4、§5.4 |
| [infra/network.tf](../../../infra/network.tf) | VPC、子网（Private Google Access）、Cloud NAT | §4.5 |
| [infra/outputs.tf](../../../infra/outputs.tf) | 输出 `workflow_name`、`batch_service_account`、`catalog_warehouse` | §5.6 |
| [Makefile](../../../Makefile) | `publish-batch` / `batch-run` / `maintenance-run` 与手工提交 JSON | §5.6、§10 |
| [scripts/bootstrap.sh](../../../scripts/bootstrap.sh) | 创建 BigLake catalog、生成密码、发布 PySpark 脚本到 GCS | §6.5 |
| [docs/operations.md](../../../docs/operations.md) | 生产巡检、告警、备份恢复、批处理故障 Playbook | §8 |
| [docs/security.md](../../../docs/security.md) | IAM 矩阵、CVE 治理、依赖升级原则 | §4.9、§8.6 |

### 0.5 术语约定

- **batch（批次）**：Dataproc Serverless `Batches` API 创建的一次无状态 Spark 应用运行实例，有唯一 operation / batch 资源名。
- **runtime SA**：Spark 作业代码运行时使用的服务账号，本仓库为 `lakehouse-batch@<project>.iam.gserviceaccount.com`。
- **orchestrator SA**：Cloud Workflows 执行时使用的服务账号，本仓库为 `lakehouse-orchestrator@...`。
- **lookback（回看窗口）**：每次批处理重新扫描的 bronze 文件时间范围，本仓库由 `--lookback-hours`（默认 24）控制。
- **MERGE**：Spark/Iceberg 的行级 DML，根据匹配条件对目标表执行 UPDATE / INSERT，本仓库用于实现按 `event_id` 的幂等 upsert。

---

## §1 批处理基础与 Lakehouse 批处理架构

### 1.1 什么是批处理，何时选批处理

批处理（batch processing）是对**有界数据集**（bounded data）按固定调度或手工触发的离线计算：输入是一个有限集合（一次扫描一个目录、一个时间窗口、一张表），输出在作业结束后完整可用。

| 维度 | 批处理 | 流处理（本仓库 Dataflow 链路） |
| --- | --- | --- |
| 输入 | 有界：GCS 上已落盘的文件 / Iceberg 表快照 | 无界：Pub/Sub 持续到达的消息 |
| 延迟 | 分钟～小时级（调度周期决定） | 秒级（本仓库 4s 窗口 + 2s 缓冲） |
| 计算语义 | 可做全局排序、大规模 JOIN、窗口去重、MERGE | 受窗口/状态限制，通常做增量聚合与简单转换 |
| 成本形态 | 按作业运行时长按需计费（Serverless） | 常驻 worker，按小时计费 |
| 失败恢复 | 重跑整个批次（要求幂等） | checkpoint / 自动重启 + 下游幂等 |
| 本仓库角色 | 把 bronze 整合成可查询的 silver 事实表、维护表健康 | 低延迟写 bronze 与 ClickHouse |

**为什么 Lakehouse 需要批处理？** 流式层为了低延迟，通常会写大量小文件、不做全局去重、只保证 at-least-once；批处理层负责把这些原始数据**收敛**为干净、去重、可回溯的开放表格式（Iceberg），并承担表维护（压缩、过期快照）。这种「流批一体、湖存储为事实源」的组合就是本仓库的核心设计。

### 1.2 分层：raw → bronze → silver → gold

```mermaid
flowchart TD
    RAW["Raw<br/>Pub/Sub JSON 消息"] -->|"Dataflow 解析/校验"| B["Bronze<br/>gs://bucket/bronze/events/<br/>Zstd Parquet，原始事件粒度，只追加"]
    B -->|"每日 Dataproc Serverless<br/>去重 + MERGE"| S["Silver<br/>lakehouse.silver.events<br/>Iceberg v2，按 days(ts) 分区，按 event_id 唯一"]
    S -->|"后续聚合/宽表（演进）"| G["Gold<br/>面向 BI 的指标表/宽表"]
    S -.->|"回灌/重建"| CH["ClickHouse 服务层"]
```

| 层 | 本仓库位置 | 格式/技术 | 写入方 | 职责 |
| --- | --- | --- | --- | --- |
| Raw | Pub/Sub `lakehouse-<env>-events-raw` | JSON | 业务系统 | 事件原始载荷，7 天保留（Pub/Sub 默认） |
| Bronze | `gs://<bucket>/bronze/events/` | Parquet + Zstd，按 60s 窗口滚动文件 | [ingest.py](../../../pipelines/streaming/ingest.py) | 事实源、可重算；生命周期 30 天降 Nearline、90 天降 Coldline |
| Silver | `lakehouse.silver.events`（BigLake catalog `lakehouse`） | Iceberg v2，Parquet + Zstd，`PARTITIONED BY (days(ts))` | [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) | 去重、可查询、按 `event_id` 幂等更新 |
| Gold | 仓库尚未定义 | — | — | 教学/生产演进空间：日活、漏斗、会话化等聚合表 |
| 服务层 | ClickHouse `lakehouse.events` | `ReplicatedReplacingMergeTree`，90 天 TTL | [ingest.py](../../../pipelines/streaming/ingest.py) | 秒级实时查询；派生数据，可重建 |

数据契约（见 [README 数据契约](../../../README.md)）：`event_id` / `event_type` / `ts` 必填，`payload` 为 JSON 字符串（≤1MB）；bronze 与 silver 都保持 5 列：`event_id STRING`、`event_type STRING`、`ts TIMESTAMP`、`source STRING`、`payload STRING`。

### 1.3 幂等性：批处理的第一原则

**幂等（idempotency）** 指同一作业对同一逻辑输入执行 1 次与执行 N 次，最终结果相同。批处理必须幂等，因为调度会重试、运维会手动重跑、故障后需要回填（backfill）。

本仓库通过三件事实现「近似 exactly-once」：

1. **确定性去重**：批次内按 `event_id` 分组、按 `ts` 降序取第一条（`row_number() == 1`），同一条事件在批次内只保留最新版本。
2. **确定性 MERGE**：`MERGE INTO ... ON target.event_id = source.event_id`，匹配时仅当 `source.ts >= target.ts` 才 `UPDATE SET *`，否则忽略；未匹配则 `INSERT *`。相同输入重跑得到相同表内容。
3. **条件保护**：`source.ts >= target.ts` 防止乱序或重跑把已更新的记录回退为旧值。

> **注意**：严格来说这是「**结果幂等**」而非「精确一次执行」。如果作业在提交 Iceberg 快照后、返回前崩溃，重跑会再次执行 MERGE，但结果仍一致——这正是结果幂等的价值。Iceberg 的原子快照提交保证了表在任意时刻只暴露完整一致的状态。

```mermaid
flowchart LR
    T0["now - lookback_hours"] --> W["扫描 mtime 落在<br/>[now-24h, now+5min) 的 bronze Parquet"]
    W --> R["spark.read.parquet(*files)"]
    R --> D["dedupe_batch:<br/>Window.partitionBy(event_id)<br/>orderBy(ts desc) + row_number()=1"]
    D --> M{"MERGE INTO<br/>event_id 匹配?"}
    M -->|"未匹配"| I["INSERT *"]
    M -->|"已匹配且 source.ts >= target.ts"| U["UPDATE SET *"]
    M -->|"已匹配但 source.ts 早于 target.ts"| K["忽略（保留目标版本）"]
    I --> C["Iceberg 提交新快照"]
    U --> C
    K --> C2["无行变更，仍是一次成功提交/无提交"]
```

### 1.4 增量 vs 全量、回看窗口与迟到数据

| 策略 | 做法 | 优点 | 代价 | 本仓库选择 |
| --- | --- | --- | --- | --- |
| 全量重算（full refresh） | 每次读全部 bronze 重写目标表 | 逻辑简单、可自愈 | 数据量增长后线性变慢，重写成本高 | 不用于每日作业 |
| 增量（incremental） | 只处理上次水位之后的文件 | 成本低、延迟可控 | 依赖水位与文件命名，漏文件难发现 | 采用「时间窗口 + 幂等 MERGE」 |
| 时间窗口增量（lookback） | 每次读最近 N 小时内修改过的文件，靠幂等 MERGE 吸收重复 | 容忍延迟与乱序；无需维护精确水位；重跑天然安全 | 窗口内文件被重复读取（24h 窗口约 2 次重叠） | ✅ `--lookback-hours`，默认 24 |

**为什么用「修改时间 mtime」而不是事件时间？**

- bronze 文件由 Dataflow 按 60s 处理窗口写出，文件内的 `ts` 是事件发生时间（可能早于写入时间），而 `mtime` 是对象最后修改时间，能反映「最近才落盘」的文件。
- 迟到事件（例如上游延迟 6 小时补发）虽然 `ts` 较旧，但文件 `mtime` 是新的，仍会落入 lookback 窗口被批处理捕获。若只按事件时间切分，就会漏掉这些迟到数据。
- 代价是依赖 GCS 对象的 mtime 准确性；GCS 对象创建/覆盖都会更新 mtime，通常可靠。

**迟到数据（late-arriving data）处理**：

1. bronze 只追加，不丢弃迟到事件；
2. lookback 窗口自动覆盖最近 24 小时落盘的文件；
3. 若上游延迟超过 24 小时，应调大 `batch_lookback_hours`（[infra/variables.tf](../../../infra/variables.tf)），代价是每次扫描更多文件；
4. 极端情况下做一次性回填（backfill），见 §8.3。

**回看窗口的时间边界**（见 [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py)）：

```python
now = datetime.now(timezone.utc)
start_ms = int((now - timedelta(hours=args.lookback_hours)).timestamp() * 1000)
end_ms = int((now + timedelta(minutes=5)).timestamp() * 1000)
```

- 区间是左闭右开 `[start_ms, end_ms)`；
- `end_ms` 加了 5 分钟容差，避免作业机器与 GCS 的时钟偏差导致「刚好在运行开始瞬间落盘」的文件被漏掉；配合幂等 MERGE，多读几分钟不会产生重复。

### 1.5 批处理架构图（专用）

下图对应任务要求的**批处理数据路径**：GCS bronze → Dataproc Serverless → BigLake Iceberg REST Catalog → GCS warehouse。

```mermaid
flowchart LR
    subgraph P1["1. 输入"]
        BR[("GCS bronze<br/>Parquet 文件（按窗口）")]
    end
    subgraph P2["2. 计算（Dataproc Serverless Batch）"]
        DRV["Driver JVM<br/>PySpark 脚本"]
        EXE["Executors<br/>动态分配"]
        DRV --> EXE
        EXE --> DRV
    end
    subgraph P3["3. 元数据控制面"]
        RC["BigLake Iceberg<br/>REST Catalog"]
        MET[("Metastore<br/>表定义 / 快照 / manifest list 指针")]
        RC --- MET
    end
    subgraph P4["4. 存储"]
        WH[("GCS warehouse<br/>gs://bucket/lakehouse/<br/>data/ + metadata/")]
    end
    BR -->|"列出 mtime 窗口内文件<br/>spark.read.parquet"| DRV
    DRV -->|"loadTable / commitTable<br/>HTTP + OAuth"| RC
    DRV -->|"GCSFileIO 写入"| WH
    EXE -->|"读取分片"| BR
    EXE -->|"写入数据文件"| WH
    RC -.->|"返回 metadata 位置与凭据"| DRV
```

### 1.6 编排时序图（专用）

下图展示 Cloud Scheduler → Cloud Workflows → Dataproc Batches API → operation 轮询 → Spark 运行时 → GCS/Catalog 的完整时序（对应 [infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) 与 [infra/orchestration.tf](../../../infra/orchestration.tf)）。

```mermaid
sequenceDiagram
    autonumber
    participant SCH as Cloud Scheduler
    participant WF as Cloud Workflows
    participant API as Dataproc Batches API
    participant RT as Serverless Spark Driver/Executors
    participant GCS as GCS
    participant RC as BigLake REST Catalog
    SCH->>WF: POST /executions（OAuth token=scheduler SA）<br/>body.argument = JSON 参数
    WF->>API: googleapis.dataproc.v1.projects.locations.batches.create
    API-->>WF: operation（done=false）
    API->>RT: 拉起 batch（runtime SA=lakehouse-batch）
    loop 每 30 秒轮询（sys.sleep）
        WF->>API: operations.get(name=operation.name)
        API-->>WF: op（done / error）
    end
    RT->>GCS: listStatus(bronze/events) 过滤 mtime
    RT->>GCS: spark.read.parquet(*files)
    RT->>RC: CREATE NAMESPACE/TABLE IF NOT EXISTS
    RT->>GCS: 写数据/元数据文件
    RT->>RC: MERGE 提交新快照（commitTable）
    API-->>WF: op.done=true，op.error=null
    WF-->>SCH: return "Dataproc batch finished: " + operation.name
    Note over WF,SCH: 若 op.error 非空：raise op.error，工作流执行标记为 FAILED
```

### 1.7 小结与检查点

- 批处理的四大关键词：**有界输入、调度触发、幂等结果、可重跑**。
- 本仓库用「lookback 窗口 + 批次去重 + 条件 MERGE」实现无需维护水位的增量幂等。
- bronze 是事实源，silver 是可查询的开放表格式，ClickHouse 是可重建的派生服务层。
- 记住两条链路：**数据链路**（bronze → Serverless → REST Catalog → GCS warehouse）与**编排链路**（Scheduler → Workflows → Batches API → operation 轮询）。

---

## §2 Spark 核心原理

> 本章解释「Spark 如何把一个 DataFrame/SQL 变成分布式任务」。理解这些原理后，§3 的编码规范和 §7 的调优就不再是死记硬背。

### 2.1 Driver / Executor 与运行时结构

```mermaid
flowchart TB
    subgraph D["Driver（1 个 JVM，运行你的 main()）"]
        MAIN["PySpark 用户代码<br/>SparkSession.builder.getOrCreate()"] --> CAT["Catalyst<br/>解析 → 分析 → 优化 → 物理计划"]
        CAT --> DAGS["DAGScheduler<br/>按 shuffle 边界切分 Stage"]
        DAGS --> TS["TaskScheduler<br/>把 Task 派发给 Executor"]
    end
    subgraph E["Executors（JVM 进程，可动态增减）"]
        T1["Task（每分区 1 个）<br/>Execution 内存"]
        T2["Task（每分区 1 个）"]
        SM[("BlockManager<br/>缓存 / Shuffle 读")]
    end
    TS -->|"序列化 Task + 闭包"| T1
    TS -->|"序列化 Task + 闭包"| T2
    T1 -->|"Shuffle Write 到磁盘"| SH[("Shuffle 数据<br/>本地盘 / 远端 Shuffle 服务")]
    SH -->|"Shuffle Read"| T2
    D -->|"通过 GCSFileIO / Hadoop FS 读写"| GCS["GCS 对象存储"]
    D -->|"REST 调用 loadTable / commitTable"| RC["BigLake REST Catalog"]
```

- **Driver**：执行你的 Python 代码（通过 Py4J 与 JVM 通信）、构建逻辑计划、调度任务、提交 Iceberg 事务。`collect()`、`count()`、`show()` 会把结果拉回 Driver，数据量大时可能撑爆 Driver 内存。
- **Executor**：真正执行 Task 的 JVM，读取输入分片、做计算、写 shuffle 与输出文件。
- **Dataproc Serverless 中**：Driver 和 Executor 都由服务托管，你只提交 `pysparkBatch` 与配置，无需管理机器；Executor 数量由服务动态扩缩（见 §4.7）。

### 2.2 惰性求值、转换与行动、DAG

Spark 的 DataFrame API 是**惰性（lazy）** 的：定义转换（transformation）时只构建逻辑计划，不立即计算；直到遇到行动（action）才触发执行。

| 类别 | 示例 | 行为 |
| --- | --- | --- |
| Narrow transformation（窄转换） | `select`、`filter`、`withColumn`、`drop` | 每个输入分区只对应一个输出分区，可流水线（pipeline）执行，不产生 shuffle |
| Wide transformation（宽转换） | `groupBy().agg()`、`join`（非 broadcast）、`distinct()`、`orderBy()`、`Window.partitionBy`（未按分区键分布时） | 需要跨分区重分布数据，产生 shuffle |
| Action（行动） | `count()`、`collect()`、`show()`、`write`、`spark.sql("MERGE ...")` 中的行级 DML | 触发 Job 执行 |

```python
# 惰性：以下三行都不会立刻读数据
df = spark.read.parquet("gs://bucket/bronze/events/part-*.parquet")   # 定义读取
staged = df.filter("event_type <> ''").withColumn("y", F.year("ts"))  # 转换
# 行动：到这里才生成并执行 Job
staged.writeTo("lakehouse.silver.events").append()
```

**DAG（有向无环图）**：Spark 把转换链编译成 DAG，再进行切分。DAG 的意义在于：① 全局优化（谓词下推、列裁剪、合并相邻窄转换）；② 失败时只重算丢失分区；③ 在宽依赖处切分 Stage 以实现流水线。

### 2.3 Job / Stage / Task 与 Shuffle

- **Job**：每个 action 触发一个 Job（某些 SQL 命令如 `MERGE` 内部也会触发多个 Job）。
- **Stage**：Job 按 shuffle 依赖切成若干 Stage；一个 Stage 内是一串可流水线的窄转换。
- **Task**：一个 Stage 中，每个输入分区对应一个 Task；Task 数 ≈ 该 Stage 最后一个 RDD/DataFrame 的分区数。并行度由 `spark.default.parallelism` / `spark.sql.shuffle.partitions` / 文件切分决定。

```mermaid
flowchart LR
    subgraph N["窄依赖（无 Shuffle，可在同一 Stage 流水线执行）"]
        A1["分区 0"] --> B1["filter → map"]
        A2["分区 1"] --> B2["filter → map"]
    end
    subgraph W["宽依赖（Shuffle，切开 Stage 边界）"]
        B1 --> X["Shuffle Write<br/>按 key 分区落盘"]
        B2 --> X
        X --> Y1["Shuffle Read → 聚合<br/>输出分区 0"]
        X --> Y2["Shuffle Read → 聚合<br/>输出分区 1"]
    end
    subgraph S["Stage 边界"]
        S0["Stage 0（读 + 窄转换）"] --> S1["Stage 1（聚合/排序）"]
    end
```

**Shuffle 为什么昂贵？** 需要把中间结果序列化、写盘、经网络传输、再反序列化，且可能产生大量小文件和 GC 压力。调优的核心就是：**减少不必要的 shuffle、控制 shuffle 分区数、避免数据倾斜**。

### 2.4 分区（Partition）与并行度

- **分区是 Spark 并行的最小单位**：一个分区由一个 Task 处理。
- 输入文件的分区数由文件大小与 `spark.sql.files.maxPartitionBytes`（默认 128MB）决定；Iceberg/Parquet 还受文件可切分性（splittable）影响。
- 当前数据量下，本仓库的 bronze 文件由 60s 窗口生成，文件多而小：读取时会合并成任务分片（`maxPartitionBytes`），不会「一个文件一个 task」到无限多，但文件列表（`listStatus`）与元数据开销随文件数增长。
- 写出的分区数决定目标文件数：`df.repartition(n)` 会 shuffle，`df.coalesce(n)` 不 shuffle 但只能减少分区。

### 2.5 Catalyst 优化器与 Tungsten / 全阶段代码生成

**Catalyst** 是 Spark SQL 的规则+成本优化器，流程：

1. **解析（Parse）**：SQL / DataFrame 转为未解析的逻辑计划（Unresolved LogicalPlan）。
2. **分析（Analyze）**：用 Catalog 解析表名、列类型、schema（Iceberg 表元数据在此被读取）。
3. **优化（Optimize）**：应用规则，如谓词下推、列裁剪、常量折叠、分区裁剪（partition pruning）、空值传播、Join 重排。
4. **规划（Plan）**：选择物理算子（BroadcastHashJoin vs SortMergeJoin、HashAggregate 等）。
5. **代码生成（Codegen）**：Tungsten 将算子融合为 Java 字节码，减少虚函数调用与中间对象分配。

**Tungsten** 还包括：堆外内存管理、二进制格式（UnsafeRow）、缓存敏感排序等。对于使用者而言，最直接的收益是：**用 DataFrame/SQL 而不是手写 Python UDF**。Python UDF 需要在 JVM 与 Python worker 之间序列化数据，通常显著慢于内置表达式，特别是逐行 UDF。

```sql
-- 查看优化后的计划（实验中可加在作业里或交互式查看）
EXPLAIN FORMATTED
SELECT event_type, count(*) FROM lakehouse.silver.events GROUP BY event_type;
```

### 2.6 AQE（Adaptive Query Execution，自适应查询执行）

AQE 在运行时根据 **Stage 统计信息（实际数据量、分区大小）** 动态调整物理计划。Spark 3.2 起默认开启，Spark 4.0 继续默认开启。

```mermaid
flowchart LR
    P1["初始物理计划<br/>shuffle partitions = 200"] --> E1["执行 map 侧 Stage"]
    E1 --> S["收集运行时统计<br/>每个分区实际大小"]
    S --> D{"AQE 决策"}
    D -->|"合并小分区"| C1["Coalesce shuffle partitions<br/>如 200 → 8"]
    D -->|"发现倾斜分区"| C2["Skew Join 拆分<br/>大分区拆成多个子分区"]
    D -->|"表实际很小"| C3["SortMergeJoin 临时转 BroadcastJoin"]
    C1 --> E2["执行 reduce 侧 Stage"]
    C2 --> E2
    C3 --> E2
```

主要参数（通用 Spark 配置；本仓库未显式设置，使用 runtime 默认值）：

| 配置 | 默认（Spark 4.0） | 作用 |
| --- | --- | --- |
| `spark.sql.adaptive.enabled` | `true` | 总开关 |
| `spark.sql.adaptive.coalescePartitions.enabled` | `true` | 合并相邻小 shuffle 分区 |
| `spark.sql.adaptive.skewJoin.enabled` | `true` | 拆分倾斜 join 分区 |
| `spark.sql.adaptive.autoBroadcastJoinThreshold` | 同 `autoBroadcastJoinThreshold`（10MB 级别） | 运行时广播阈值 |
| `spark.sql.adaptive.localShuffleReader.enabled` | `true` | 分区合并后使用本地 shuffle reader |

### 2.7 内存模型

```mermaid
flowchart TD
    TOT["Executor 总内存 =<br/>spark.executor.memory + memoryOverhead + offHeap"] --> HEAP["JVM 堆（spark.executor.memory）"]
    TOT --> OVER["Overhead（spark.executor.memoryOverhead）<br/>JVM 自身、Python worker、NIO 等"]
    TOT --> OFF["堆外（spark.memory.offHeap.enabled/size）<br/>默认关闭"]
    HEAP --> UM["User Memory（约 40%）<br/>用户数据结构 / UDF 对象 / 元数据"]
    HEAP --> SM["Spark Memory（约 60%，spark.memory.fraction=0.6）"]
    SM --> EX["Execution Memory<br/>join / sort / aggregate / shuffle"]
    SM --> ST["Storage Memory<br/>cache / broadcast<br/>（storageFraction 默认 0.5）"]
    EX <-->|"可互相借用；溢出到磁盘"| ST
```

- **内存不足的典型表现**：`Container killed by YARN/GC overhead`、`FetchFailed`、任务重试、spill（磁盘溢写）急剧增加、`OutOfMemoryError`。
- **常见误区**：以为 `spark.executor.memory` 越大越好。Executor 过大延长 GC 停顿、降低容器调度弹性；在 Serverless 上 Executor 规格由服务选择，-tuning 入口有限，所以更应通过**减少 shuffle、控制分区、避免数据倾斜、控制 collect** 来降内存压力。
- **Python 侧内存**：PySpark 的 Python worker 进程内存不属于 JVM 堆，会计入 container overhead；用 `mapInPandas`/`applyInPandas` 处理大 pandas 分片时尤其要注意。

### 2.8 缓存、Broadcast 与检查点

```python
from pyspark import StorageLevel

# 同一 DataFrame 被多次 action 使用时，缓存可避免重复计算（代价：占用 Storage Memory）
events = spark.table("lakehouse.silver.events").where("event_type = 'page_view'")
events.cache()          # 或 persist(StorageLevel.MEMORY_AND_DISK)
events.count()          # 触发填充缓存
events.groupBy("source").count().show()
events.unpersist()      # 用完显式释放

# Broadcast：小表（默认阈值 spark.sql.autoBroadcastJoinThreshold ≈ 10MB）广播到每个 Executor，避免 shuffle 大表
small = spark.table("lakehouse.silver.dim_source")   # 通用能力示例，仓库暂无此表
df.join(F.broadcast(small), "source", "left")
```

- **Broadcast 的代价**：广播变量会在 Driver 收集并分发到 Executor；表太大导致 Driver OOM 或 Executor 网络压力。不要随意 `broadcast()` 大表。
- **Checkpoint**：切断 lineage、将数据物化到可靠存储，适用于迭代算法或超长 lineage；普通 ETL 一般不需要。

### 2.9 容错与血缘（Lineage）

- Spark 是**基于血缘的容错**：每个 RDD/DataFrame 记录其父分区与转换逻辑；某个分区丢失时，只需重算该分区。
- Shuffle 文件本身是容错的边界：若 Shuffle 失败，会重跑上游 Stage 重新生成 Shuffle 数据（`spark.shuffle.file.buffer` 等参数影响效率）。
- **输出端容错**：文件写入（如 `append`）本身不是事务性的，失败重试可能留下部分文件或重复数据；因此本仓库不在 Spark 侧依赖「写文件恰好一次」，而是用 **Iceberg 的原子快照提交 + MERGE 幂等** 来保证结果正确。
- 在 Dataproc Serverless 上，如果 Executor 失败，服务会重试任务；如果 Driver 失败则批次失败，交给 Workflows 报错并由调度/人工重跑。

### 2.10 DataFrame / SQL 常用操作速查

| 需求 | DataFrame API | SQL |
| --- | --- | --- |
| 读 Parquet | `spark.read.parquet(*paths)` | `SELECT * FROM parquet.\`gs://...\`` |
| 读 Iceberg 表 | `spark.table("lakehouse.silver.events")` | `SELECT * FROM lakehouse.silver.events` |
| 显式 schema 解析 JSON | `F.from_json(col, schema)` | `from_json(payload, '...')` |
| 取每组最新一条 | `F.row_number().over(w) == 1` | `ROW_NUMBER() OVER (...) = 1` |
| 取每组最大值对应行 | `F.max_by("ts", "ts")` | `max_by(ts, ts)` |
| 去重（整行或子集列） | `df.dropDuplicates(["event_id"])` | `SELECT DISTINCT ...` / 窗口 |
| 行级 upsert | — | `MERGE INTO ...` |
| 查看计划 | `df.explain("formatted")` | `EXPLAIN FORMATTED ...` |

> 下文继续以本仓库的 PySpark 作业为主线，把上述能力落到「生产可用的批处理作业模板」上。

---

## §3 PySpark 生产级编码

### 3.1 生产作业骨架

一个可重跑、可测试、易排障的 PySpark 批处理作业，通常包含固定的几个阶段：

```mermaid
flowchart TD
    A["1. parse_args()<br/>参数显式、默认值清晰"] --> B["2. 参数校验<br/>表名三段式 / catalog 一致性"]
    B --> C["3. build_spark()<br/>catalog、IO、默认库配置"]
    C --> D["4. 发现输入<br/>lookback 过滤文件"]
    D --> E{"输入为空?"}
    E -->|"是"| F["记录日志并 return（退出码 0）"]
    E -->|"否"| G["5. 读入 + 显式 schema 转换"]
    G --> H["6. 纯函数转换<br/>去重 / 标准化 / 脱敏"]
    H --> I["7. 数据质量门禁<br/>断言 / 隔离坏数据（推荐扩展）"]
    I -->|"失败"| X["抛异常 → 非零退出码<br/>Workflows raise op.error"]
    I -->|"通过"| J["8. 幂等写出<br/>MERGE INTO / overwritePartitions"]
    J --> K["9. 输出指标日志<br/>行数 / 文件数 / 耗时"]
    K --> L["finally: spark.stop()"]
    F --> L
```

对应到本仓库 [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py)：`parse_args` → 表名校验 → `build_spark` → `list_recent_parquet` → `ensure_table` → `dedupe_batch` → `MERGE INTO` → `count()` → `finally: spark.stop()`。第 7 步「数据质量门禁」在仓库当前版本中是**建议扩展**，下文给出参考写法。

### 3.2 显式 Schema 与 JSON 处理

**为什么必须显式声明 schema？**

- `spark.read.parquet()` 从文件 footer 推断 schema 较快，但上游一旦变更字段类型（如 `ts` 从毫秒整数变字符串），推断可能静默产生 `null` 或不兼容类型。
- `from_json` 若不传 schema 会得到 `STRING`/`STRUCT<value: STRING>` 等非预期结果；显式 `StructType` 是唯一可靠方式。
- 显式 schema 是上下游**契约的代码化**，也是单元测试的断言目标。

本仓库上游 bronze 的 schema 定义在 [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py)：

```python
EVENTS_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("ts", pa.timestamp("ms", tz="UTC"), nullable=False),
        pa.field("source", pa.string(), nullable=False),
        pa.field("payload", pa.string(), nullable=False),
    ]
)
```

对应到 PySpark 的 Iceberg 表 schema（见 `ensure_table` 的 DDL）：`event_id STRING NOT NULL, event_type STRING NOT NULL, ts TIMESTAMP NOT NULL, source STRING NOT NULL, payload STRING NOT NULL`。注意：Parquet 的 `timestamp("ms", tz="UTC")` 在 Spark 中读为 `TimestampType`（会话时区通常为 UTC），与 Iceberg 表 `ts TIMESTAMP`（无时区）按 UTC 语义对齐。

**解析 `payload`（String 内的任意 JSON）**：

```python
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType

payload_schema = StructType([
    StructField("url", StringType()),
    StructField("referrer", StringType()),
    StructField("duration_ms", LongType()),
])

events = spark.table("lakehouse.silver.events")
parsed = (
    events
    .withColumn("p", F.from_json("payload", payload_schema))
    .select("event_id", "event_type", "ts", "source", "p.url", "p.referrer", "p.duration_ms")
)
```

**反向序列化**：`F.to_json(F.struct("url", "referrer"))` 可把结构化字段重新压回 JSON 字符串（例如写回 ClickHouse 前统一 payload 格式）。`from_json` 解析失败默认返回 `null` 结构，可用 `F.from_json(..., options={"mode": "PERMISSIVE"})`（默认）、`FAILFAST`、`DROPMALFORMED` 控制；生产上建议先解析、再把 `p` 为 null 的行路由到隔离区，而不是直接 DROP。

### 3.3 窗口函数与去重模式

**场景**：同一 `event_id` 可能因上游重试、流式 at-least-once 投递出现多条记录，需要保留 `ts` 最新（相等时保留任意一条即可，结果确定要求排序键稳定）。

**模式 A：`row_number()` —— 本仓库 `dedupe_batch` 的实现（本仓库实现）**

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

- `Window.partitionBy("event_id")` 会把相同 `event_id` 的行 shuffle 到同一分区（宽依赖）；`orderBy(ts desc)` 在分区内排序。
- `row_number()` 在 tie（相同 `event_id` 且相同 `ts`）时结果可能不确定；若 tie 行内容不同，建议追加稳定排序键（如 `payload` 或输入文件名）以保证重跑结果一致。
- 该函数是**纯 DataFrame 转换**，不依赖 SparkSession 外部状态，便于单测（见 §3.8）。

**模式 B：`dropDuplicates` —— 更简洁但不判断时间**

```python
# 整行去重或按子集列去重；无法保证保留的是 ts 最新的一条（结果取决于扫描顺序，不确定）
deduped = raw_df.dropDuplicates(["event_id"])
```

仅当重复行内容完全一致（或业务上任意一条等价）时才推荐。本仓库事件可能更新，因此使用 `row_number()` 而非 `dropDuplicates`。

**模式 C：`max_by` / 聚合（`argMax` 等价物）**

```python
# 每个 event_id 取 ts 最大的整行（Spark 3.0+ max_by；若只需要 ts 最大可用 max）
latest = raw_df.groupBy("event_id").agg(
    F.max_by(F.struct("event_type", "ts", "source", "payload"), "ts").alias("latest")
).select("event_id", "latest.*")
```

`max_by(x, y)` 返回与 `y` 最大值关联的 `x`，等价于 ClickHouse 的 `argMax(x, y)`。相比 `row_number()`，它在聚合时不需要全局排序，某些数据分布下内存更友好；缺点是对 tie 的处理同样依赖实现，且不能像窗口函数那样轻松保留多列外的排序逻辑。

**其他常用窗口**：

| 窗口 | 用途 | 注意 |
| --- | --- | --- |
| `Window.partitionBy("event_id").orderBy(F.col("ts").desc())` | 每组最新 | shuffle 键分布不均时可能倾斜（热点 `event_id`） |
| `Window.orderBy("ts")`（无 partitionBy） | 全局序号/累计 | 所有数据汇总到极少数分区，**禁止用于大表** |
| `Window.partitionBy("source").orderBy("ts").rowsBetween(-9, 0)` | 滑动窗口统计 | 会缓存分区内数据，注意内存 |
| `F.lag`/`F.lead` | 相邻事件间隔/会话化 | 依赖窗口排序稳定性 |

### 3.4 Join、数据倾斜与处理策略

**Join 策略选择**（Spark 自动决定，可用 hint 覆盖）：

| 策略 | 触发条件（简化） | 适用 | 风险 |
| --- | --- | --- | --- |
| Broadcast Hash Join | 一侧小于 `spark.sql.autoBroadcastJoinThreshold` 或显式 `F.broadcast` | 维表/小表 | 广播过大导致 Driver/Executor OOM |
| Sort Merge Join | 两侧都大，等值 join | 默认大表 join | 双侧 shuffle + 排序，开销大 |
| Shuffle Hash Join | 一侧较小但超过广播阈值 | 内存足够 | 分区过大 OOM |
| Broadcast Nested Loop | 非等值 join | 极小表 | 代价高，尽量避免 |

**数据倾斜（skew）**：少数 key 的数据量远大于其他 key，导致个别 Task 极慢甚至失败。

```mermaid
flowchart LR
    A["Join 输入按 key 哈希分区"] --> B["分区 0：100 万行"]
    A --> C["分区 1：1 千行"]
    A --> D["分区 2：1 千行"]
    B --> E["Task 0 长时间运行<br/>Stage 被拖慢"]
    C --> F["Task 1 快速完成"]
    D --> F
    E --> G["诊断：Spark UI 中 Task 时长分布<br/>或 AQE skew 事件"]
    G --> H["处置：AQE skewJoin 拆分 / 过滤热点 key / 加盐（salting）/ 广播小表 / 预聚合"]
```

**处理手段**：

1. **依赖 AQE 自动拆分**：`spark.sql.adaptive.skewJoin.enabled=true`（默认），设置合理的 `skewedPartitionFactor` / `skewedPartitionThresholdInBytes`。
2. **把大表与小表 join 变成广播**：若其中一侧是维表（如 `source` 映射表），小表直接 `F.broadcast` 或依赖自动广播，避免大表 shuffle 并免去 skew。
3. **热点 key 单独处理**：例如某个 `event_id` 异常高频，可先过滤出来单独 join，再 `union` 回其他部分。
4. **加盐（salting）**：给大表 key 拼接随机前缀 `0..N-1`、小表复制 N 份，使原本一个分区变成 N 个。通用手段，会放大另一侧数据，谨慎使用。
5. **预聚合**：若 join 前能做 `groupBy` 汇总，先聚合减小数据量。
6. **区分 null key**：大量 `null` 在 shuffle 时集中到同一分区，join 条件可显式过滤或随机化 null key。

**Join 正确性提醒**：join 前确认键是否唯一；不唯一会产生笛卡尔放大。`left` join 后对右表字段过滤要放在 `WHERE` 前判断语义（`WHERE right.col IS NULL` 会退化到 anti join 效果，与 `left_anti` 区分）。

### 3.5 幂等写出：Iceberg MERGE INTO 与覆盖写

**模式 1：MERGE INTO（本仓库每日作业采用）**

```sql
MERGE INTO lakehouse.silver.events AS target
USING staged_events AS source
ON target.event_id = source.event_id
WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

要点：

- **源必须按匹配键唯一**：本仓库先在全批次去重，避免同一 `event_id` 在 source 中出现两行导致 MERGE 语义错误（Iceberg 要求 source 在 ON 条件上唯一，否则可能报错或行为未定义）。
- **匹配条件可带额外谓词**：`WHEN MATCHED AND source.ts >= target.ts` 让旧数据不覆盖新数据。
- **`UPDATE SET *` / `INSERT *`**：按列名匹配（要求源与目标列顺序无关、列集合一致）；生产上若可能不一致，写显式列列表更稳健。
- **原子性**：Spark + Iceberg 将 MERGE 作为一次性提交的 Iceberg 快照，失败不会留下半写状态。
- 仓库实现依赖 `spark.sql.extensions=...IcebergSparkSessionExtensions` 注入（见 [infra/orchestration.tf](../../../infra/orchestration.tf) 与 [Makefile](../../../Makefile) 的 `WORKFLOW_PROPERTIES`），而 Spark 4.0 中原生支持 MERGE 行级 DML。

**模式 2：动态分区覆盖（`overwritePartitions` / `replaceWhere`，通用能力）**

适合「按天/小时重算某分区」的全量重构作业：

```python
# 只覆盖 ts 落在某一天的分区（若表按 days(ts) 分区；Spark 写 Iceberg 时由 Iceberg 做分区覆盖）
day = "2026-12-19"
(
    spark.table("lakehouse.silver.events")
    .where(F.to_date("ts") == day)
    .writeTo("lakehouse.silver.staging_example")
    .overwritePartitions()
)
```

```sql
-- 用 SQL hint 精确替换指定分区
INSERT OVERWRITE TABLE lakehouse.silver.events
REPLACE WHERE days(ts) = date('2026-12-19')
SELECT ...;
```

> 说明：`replaceWhere` 要求分区表达式与表分区规范匹配；本仓库当前未使用该模式（MERGE 已满足增量幂等）。回填时若重建大批历史分区，覆盖写比逐行 MERGE 更高效。

**模式 3：`append` 仅适用于不可变追加表**：如日志归档、无更新语义的事件表。本仓库事件表有更新语义，不采用。

### 3.6 CLI 参数、日志与退出码

**参数解析**：使用 `argparse`，必填参数显式 `required=True`，提供合理默认值（如 `--rest-uri`、`--lookback-hours`）。

```python
def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="bronze Parquet -> Iceberg silver")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--bronze-path", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--rest-uri", default="https://biglake.googleapis.com/iceberg/v1/restcatalog")
    parser.add_argument("--lookback-hours", type=int, default=24)
    return parser.parse_args(argv)
```

**失败语义**：

| 情形 | 行为 | 退出码 / 结果 | 编排层表现 |
| --- | --- | --- | --- |
| 参数缺失 | `argparse` 输出 usage 到 stderr | 进程非零退出（Python 2） | batch FAILED，Workflows `raise op.error` |
| 业务校验失败（表名非三段、catalog 不一致） | `raise SystemExit("...")` | 非零（字符串消息 → 1） | 同上 |
| 输入为空 | 打印日志并正常 return | 0 | 批次 SUCCEEDED，日志「lookback files: 0」 |
| Spark/SQL 异常 | 未捕获异常向上抛出 | 非零，driver 日志含完整堆栈 | 批次 FAILED，Workflows 失败 |
| Iceberg 提交失败 / Catalog 不支持 | 异常 | 非零 | 同上，需按 §8.2 排障 |

**日志规范**：

- 使用 `print(..., flush=True)` 或 `logging` 输出带前缀、带关键指标的日志，便于 Cloud Logging 检索。仓库使用 `[bronze-to-iceberg] ...` 与 `[maintenance] ...` 前缀：
  - `lookback files: <N>`：输入文件数（0 时说明窗口内没有新文件，属于正常现象）；
  - `merged into <table>, total rows: <N>`：提交后表总行数（全表 `count()` 在大表上代价高，生产上可改为用 Iceberg 快照 summary 或去掉该统计）；
  - `rewrite_data_files: <rows>`、`expire_snapshots: <rows>`：过程返回的结果行。
- 避免把每条记录打印到 driver 日志（数据量小可以，数据量大既慢又贵）；不要打印敏感 payload。
- `spark.sparkContext.setLogLevel("WARN")` 降低 Spark 自身的 INFO 噪音，但会隐藏部分诊断信息；排障时可临时改为 INFO。

**异常处理原则**：

- **不要吞异常**：catch 后要重新抛出或让进程非零退出，否则编排层会误以为成功，数据却没写入。
- **`finally: spark.stop()`**：确保 Driver 正常释放资源、批次快速收敛（仓库两个脚本都使用 `try/finally`）。
- 需要清理临时资源或记录失败指标时，可在 `except` 中记录后 `raise`。

### 3.7 可测试的转换逻辑

把**纯转换**（DataFrame → DataFrame / 参数 → 结果）与**I/O 和 SparkSession 构建**分离，是让 PySpark 作业可单测的关键。

```python
# 推荐结构（示例）：
def transform(raw_df):            # 纯函数：不做 I/O、不依赖全局 SparkSession
    return dedupe_batch(raw_df)

def main(argv=None):
    args = parse_args(argv)
    spark = build_spark(args)
    try:
        files = list_recent_parquet(spark, ...)
        if files:
            ensure_table(spark, ...)
            staged = transform(spark.read.parquet(*files))
            write_merge(spark, staged, args.table)
    finally:
        spark.stop()
```

**本地 Spark 单测思路**（需要本地安装 `pyspark` 与对应 Java，CI 中可用 `pip install pyspark==<与 runtime 匹配的版本>`）：

```python
import unittest
from pyspark.sql import SparkSession
from bronze_to_iceberg import dedupe_batch  # 注意模块导入路径 / 包化

class DedupeBatchTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("dedupe-test")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_keeps_latest_ts_per_event(self):
        raw = self.spark.createDataFrame(
            [
                ("e1", "view", "2026-12-19T01:00:00Z", "web", "{}"),
                ("e1", "view", "2026-12-19T02:00:00Z", "web", '{"v":2}'),
                ("e2", "click", "2026-12-19T03:00:00Z", "app", "{}"),
            ],
            "event_id STRING, event_type STRING, ts TIMESTAMP, source STRING, payload STRING",
        )
        out = {r["event_id"]: r["payload"] for r in dedupe_batch(raw).collect()}
        self.assertEqual(out, {"e1": '{"v":2}', "e2": "{}"})
```

仓库当前测试（[tests/test_scripts.py](../../../tests/test_scripts.py)、[tests/test_transforms.py](../../../tests/test_transforms.py)）覆盖的是流式转换与脚本门禁，**尚未包含 PySpark 本地单测**；上例可作为引入 CI 的起点。CI 配置见 [.github/workflows/ci.yml](../../../.github/workflows/ci.yml)。

**集成测试思路**（成本更高、贴近真实）：在独立测试项目/测试桶跑一个最小的 `bronze_to_iceberg.py`（少量 Parquet → 测试 catalog/表），验证 DDL、MERGE 条件、jar 坐标与 IAM；把该测试作为 runtime / Iceberg 升级的验收门禁。

### 3.8 数据质量断言与门禁

批处理是数据进入 silver 的最后一道关卡。建议在 MERGE 之前加廉价、快速的断言（**推荐扩展，仓库当前未实现**）：

```python
from pyspark.sql import functions as F

def assert_quality(staged_df):
    """在提交 MERGE 前做门禁；失败则抛异常让批次失败。"""
    total = staged_df.count()
    bad = staged_df.filter(
        F.col("event_id").isNull()
        | (F.trim("event_id") == "")
        | F.col("event_type").isNull()
        | F.col("ts").isNull()
        | (F.length("payload") > 1_000_000)
    ).count()
    if total > 0 and bad / total > 0.001:      # 例如坏行占比 > 0.1% 则失败
        raise ValueError(f"quality gate failed: {bad}/{total} invalid rows")
    # 主键唯一性（dedupe 之后应为 0）
    dup = staged_df.groupBy("event_id").count().filter("count > 1").count()
    if dup:
        raise ValueError(f"quality gate failed: {dup} duplicated event_id")
    return total
```

**门禁设计原则**：

- **阈值化而非零容忍**：真实世界总有脏数据；用「坏行比例」「绝对数量」阈值，避免偶发 1 条坏数据让整条链路瘫痪。
- **区分阻断与告警**：主键唯一、schema 必需列缺失 → 阻断；轻微异常比例 → 告警 + 隔离。
- **把指标打出来**：行数、坏行数、重复率、最早/最晚 `ts`，用于对账与监控（§8.7）。

### 3.9 隔离区 / 死信模式（Quarantine / Dead Letter）

```mermaid
flowchart TD
    IN["输入（bronze 文件 / 待合并批次）"] --> SP["解析 + 校验"]
    SP -->|"合法"| OK["正常记录 → 去重 → MERGE 到 silver"]
    SP -->|"非法（缺字段/超长/无法解析/质量异常）"| Q["隔离区<br/>gs://bucket/quarantine/<br/>或独立 Iceberg 表 silver.events_quarantine"]
    Q --> FIX["人工/规则修复"]
    FIX -->|"修正后可重新入湖（写入 bronze 或直接重跑）"| IN
    OK --> MON["指标与告警：坏行率 / 隔离量"]
    Q --> MON
```

- **上游 Dataflow 已有死信**：解析失败的消息写入 `gs://<bucket>/deadletter/events/`（见 [ingest.py](../../../pipelines/streaming/ingest.py) 与 [docs/operations.md](../../../docs/operations.md) §7.1）。批处理侧通常不需要再次解析 JSON（payload 已统一为字符串），但仍应对结构化列做门禁。
- **批处理侧隔离**：对质量校验失败的行，不要直接丢弃或让整个 MERGE 失败；可 `filter` 出坏行写入隔离路径/隔离表（带错误原因和来源文件），好行照常 MERGE。
- **重放**：修复上游或修复规则后，将隔离数据重新投递到 bronze 或按回填流程重跑（§8.3）；因为 MERGE 幂等，重复投递是安全的。

### 3.10 本章小结

- 生产 PySpark 作业 = **显式参数与校验 + 显式 schema + 纯转换函数 + 质量门禁 + 幂等写出 + 清晰日志/退出码 + finally 释放**。
- 去重首选「窗口 `row_number()` 按时间取最新」；`dropDuplicates` 仅用于内容完全等价的重复；`max_by` 可作 `argMax` 等价物。
- MERGE 是 Iceberg 上最常用的幂等 upsert 手段；覆盖写适用于分区级重算。
- 把转换写成纯函数，才能用本地 Spark 做单测。

---

## §4 Dataproc Serverless 深度解析与部署架构

> 注：Google 最近将该产品品牌更新为 **Managed Service for Apache Spark**，部分文档域名/路径调整为 `cloud.google.com/managed-spark/docs`，但 `Dataproc Serverless`、`gcloud dataproc batches` 与 Batches API 仍在使用，且本仓库代码/REST 路径均为 Dataproc。下文统一称 Dataproc Serverless。

### 4.1 Batches API vs 常驻集群

| 维度 | Dataproc Serverless（Batches API） | Dataproc 集群（Cluster） |
| --- | --- | --- |
| 运维 | 无集群；提交 batch，服务托管 Driver/Executor | 需创建/配置/升级/扩容集群，管理 master/worker |
| 启动延迟 | 有冷启动（通常几十秒～数分钟，取决于 runtime 与依赖加载） | 集群常驻则 0，但集群本身有最低成本 |
| 适用负载 | 周期性 ETL、一次性批处理、Spark SQL、维护任务 | 交互式 Notebook/Presto/Hive、需要常驻元数据/自定义组件、超长作业 |
| 计费 | 按 DCU 秒 + shuffle 存储计费，用完即停 | 按节点 × 时长 + 管理费，即使空闲也计费 |
| 组件定制 | 受限：通过 `runtimeConfig.properties`、jar/packages、初始化受限 | 可装自定义组件、init actions（有性能/安全权衡） |
| 元数据/历史 | Spark UI 默认不可长期访问，可配 Persistent History Server（通用能力） | 可自带 History Server / Hive Metastore |
| 本仓库 | ✅ 批处理与维护作业 | ❌ 不使用 |

```mermaid
flowchart TD
    Q1{"需要常驻集群 / 交互式开发 / 自定义组件?"} -->|"是"| CL["Dataproc Cluster"]
    Q1 -->|"否"| Q2{"任务是否主要是标准 SQL 且对 Spark 生态依赖低?"}
    Q2 -->|"是"| BQ["BigQuery / 托管 SQL 优先评估"]
    Q2 -->|"否，需要 PySpark + Iceberg 写入与存储过程"| Q3{"周期性、可接受冷启动、希望零运维?"}
    Q3 -->|"是"| SL["Dataproc Serverless Batches（本仓库）"]
    Q3 -->|"否，需要极低延迟常驻"| CL
```

### 4.2 Runtime 版本与组件兼容矩阵

Dataproc Serverless 用 **runtime version** 绑定 Spark / Scala / Python / 内置库版本。本仓库使用 `2.3`：

| Runtime | Spark | Scala | 备注 |
| --- | --- | --- | --- |
| 2.0 | 3.1 | 2.12 | 较旧 |
| 2.1 | 3.3 | 2.12 | |
| 2.2 | 3.5 | 2.12 | |
| **2.3** | **4.0** | **2.13** | 本仓库 `dataproc_runtime_version = "2.3"` |

> 具体小版本与生命周期（哪些 runtime 已 EOL）以官方「Runtime version list / release notes」为准，升级前务必核对。

**Iceberg jar 必须与 Spark 主次版本、Scala 版本严格匹配**：

| 组件 | 本仓库坐标 | 说明 |
| --- | --- | --- |
| `iceberg_spark_runtime` | `org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1` | 产物名中 `4.0` = Spark 主次版本，`2.13` = Scala 版本；三者必须与 runtime 2.3 一致 |
| `iceberg_gcp_bundle` | `org.apache.iceberg:iceberg-gcp-bundle:1.10.1` | 提供 `org.apache.iceberg.gcp.gcs.GCSFileIO` 与 GCP 认证（采用 ADC / 服务账号） |
| `spark.sql.extensions` | `org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions` | 注册 Iceberg 的 SQL 扩展与存储过程（Spark 4.0 原生支持存储过程，但保留该配置兼容） |

**版本升级联动检查表**（仓库已有提示，见 [README 已知限制](../../../README.md) 与 [infra/variables.tf](../../../infra/variables.tf)）：

1. `infra/variables.tf`：`dataproc_runtime_version`、`iceberg_spark_runtime`、`iceberg_gcp_bundle` 同步修改；
2. `Makefile`：`WORKFLOW_COMMON` 中硬编码的 `"runtime_version":"2.3"` 与 `WORKFLOW_PROPERTIES` 中 jar 坐标同步修改（⚠️ 这是**重复配置点**，升级时最容易漏，建议后续改为从 Terraform output 读取或抽取变量）；
3. 在沙箱环境跑 `make publish-batch && make batch-run && make maintenance-run` 验证；
4. 检查 BigLake REST Catalog 是否兼容新版本 Iceberg 的元数据协议与存储过程。

### 4.3 一次 Batch 提交的请求结构

Cloud Workflows 的 `submit_batch.yaml` 最终调用 `batches.create`，请求体由三块组成：

| 字段 | 作用 | 本仓库取值 |
| --- | --- | --- |
| `pysparkBatch.mainPythonFileUri` | 主 Python 文件位置 | `gs://<bucket>/pipelines/bronze_to_iceberg.py` 或 `iceberg_maintenance.py` |
| `pysparkBatch.args` | 传给脚本的命令行参数列表 | `local.batch_args` / `local.maintenance_args`（Terraform 拼接） |
| `runtimeConfig.version` | Dataproc runtime 版本 | `var.dataproc_runtime_version`（默认 `2.3`） |
| `runtimeConfig.properties` | Spark 配置键值对（含 `spark.jars.packages`、catalog 配置等） | `local.batch_properties` |
| `environmentConfig.execution.serviceAccount` | 作业运行时服务账号（runtime SA） | `lakehouse-batch@<project>.iam.gserviceaccount.com` |

对应的等价 `gcloud` 命令（用于手工提交与实验）：

```bash
gcloud dataproc batches submit pyspark \
  "gs://${BUCKET}/pipelines/bronze_to_iceberg.py" \
  --region="${REGION}" \
  --version="2.3" \
  --service-account="lakehouse-batch@${PROJECT_ID}.iam.gserviceaccount.com" \
  --properties="spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1" \
  --properties="spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions" \
  --properties="spark.sql.defaultCatalog=lakehouse" \
  --properties="spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog" \
  --properties="spark.sql.catalog.lakehouse.type=rest" \
  --properties="spark.sql.catalog.lakehouse.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog" \
  --properties="spark.sql.catalog.lakehouse.warehouse=bl://projects/${PROJECT_ID}/catalogs/lakehouse" \
  --properties="spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO" \
  --properties="spark.sql.catalog.lakehouse.header.x-goog-user-project=${PROJECT_ID}" \
  -- \
  --catalog=lakehouse \
  --warehouse="bl://projects/${PROJECT_ID}/catalogs/lakehouse" \
  --project="${PROJECT_ID}" \
  --bronze-path="gs://${BUCKET}/bronze/events" \
  --table="lakehouse.silver.events" \
  --lookback-hours=24
```

> 提示：多次传 `--properties=K=V` 可避免值内逗号（如 `spark.jars.packages`）与 gcloud 列表分隔符冲突；`--` 之后是传给主 Python 文件的参数。

**为什么 catalog 配置既在 Terraform properties 中、又在脚本 `build_spark()` 里？**

- `spark.jars.packages`、`spark.sql.extensions` 等必须在 SparkSession 创建前生效，因此通过提交参数注入是最可靠的；
- 脚本里的 `build_spark()` 又显式设置了 `spark.sql.catalog.*` 等，使脚本在本地/其他提交方式（如手写 `spark-submit`）下也能正确访问 catalog；
- 两者配置一致，重复设置无害（后设置的 `builder.config` 覆盖同名项）。

### 4.4 服务账号与 IAM

本仓库为批处理链路分配了三个服务账号（见 [infra/iam.tf](../../../infra/iam.tf) 与 [docs/security.md](../../../docs/security.md) §5）：

| 服务账号 | 角色 | 用途 |
| --- | --- | --- |
| `lakehouse-batch`（runtime SA） | `roles/dataproc.worker` | 允许作为 Serverless batch 运行时身份 |
| | `roles/biglake.editor` | 读写 BigLake Iceberg REST Catalog（含 vended credentials 模式） |
| | lake 桶 `roles/storage.objectAdmin` | 读 bronze、读写 Iceberg warehouse、读 `pipelines/` 脚本 |
| `lakehouse-orchestrator`（Workflows SA） | `roles/dataproc.editor` | 提交 batch、查询 operation |
| | lake 桶 `roles/storage.objectViewer` | 提交时校验 `mainPythonFileUri` 可读 |
| | 对 `lakehouse-batch` 的 `roles/iam.serviceAccountUser` | 代表 batch SA 启动运行时（actAs） |
| `lakehouse-scheduler`（Scheduler SA） | `roles/workflows.invoker` | 调用 Workflows Executions API |
| | 对 `lakehouse-orchestrator` 的 `roles/iam.serviceAccountUser` | 以 orchestrator 身份执行工作流（actAs） |

```mermaid
flowchart LR
    SCH["Cloud Scheduler<br/>SA: lakehouse-scheduler"] -->|"roles/workflows.invoker"| WF["Cloud Workflows<br/>SA: lakehouse-orchestrator"]
    SCH -.->|"roles/iam.serviceAccountUser<br/>on orchestrator"| WF
    WF -->|"roles/dataproc.editor"| API["Dataproc Batches API"]
    WF -->|"roles/storage.objectViewer<br/>校验脚本路径"| GCS[("GCS lake 桶")]
    WF -.->|"roles/iam.serviceAccountUser<br/>on batch SA"| BSA["Runtime SA: lakehouse-batch"]
    BSA -->|"roles/dataproc.worker"| RUN["Batch Driver / Executors"]
    BSA -->|"roles/biglake.editor"| CAT["BigLake REST Catalog"]
    BSA -->|"bucket storage.objectAdmin"| GCS
```

**排障要点**：

- 若 `batches.create` 返回 `PERMISSION_DENIED`：先看是 orchestrator 缺 `dataproc.editor` 还是缺对 batch SA 的 `serviceAccountUser`（报错信息通常包含 `iam.serviceAccounts.actAs`）。
- 若 batch 能启动但脚本无法读/写：检查 runtime SA 的 `storage.objectAdmin` 与 `biglake.editor`；同时确认 Spark 配置中的 `header.x-goog-user-project` 指向已启用 BigLake API 的项目（[infra/main.tf](../../../infra/main.tf) 的 `required_apis` 包含 `biglake.googleapis.com` 与 `dataproc.googleapis.com`）。
- 遵循最小权限：不要给 batch SA `roles/editor` 或 `roles/owner`；仅访问 lake 桶内所需前缀更佳（当前实现是桶级 `objectAdmin`，可按前缀进一步收紧）。

### 4.5 网络：子网、私有 IP 与出网

仓库的 VPC 设计（[infra/network.tf](../../../infra/network.tf)）：

- VPC `lakehouse-<env>-vpc`，子网 `lakehouse-<env>-subnet`（默认 `10.10.0.0/20`），`private_ip_google_access = true` —— 使没有外部 IP 的实例仍能访问 Google API（GCS、BigLake、Logging 等）。
- Cloud Router + Cloud NAT（`AUTO_ONLY`，对子网所有 IP 段生效）—— 仅用于需要出公网的流量（如镜像拉取等）。

**Dataproc Serverless 的网络行为与注意事项**：

- 本仓库的 [submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) **没有显式设置网络/子网**，batch 默认使用项目的默认 VPC（若被删除或受组织策略限制可能失败）。若要在生产固定到 `lakehouse-<env>-subnet`，可在 workflow body 的 `environmentConfig.execution` 中增加 `subnetworkUri`（或用 `gcloud dataproc batches submit pyspark --subnet=<subnetwork>`；属通用能力，需按实际 API 字段与组织策略验证）。
- **下载 Maven 依赖需要出网**：`spark.jars.packages` 会在启动时从 Maven Central 解析并下载 Iceberg jars。如果子网没有公网且未配 Cloud NAT / Private Google Access 之外的出口，jar 下载会超时，表现为启动失败或 `ClassNotFoundException`。本仓库为 VPC 配了 Cloud NAT，正是为此类出网流量准备的。
- **更可控的替代方案（通用能力）**：预先把 `iceberg-spark-runtime` 与 `iceberg-gcp-bundle` jar 上传到 GCS（或 Artifact Registry Maven 仓库），用 `spark.jars=gs://.../iceberg-spark-runtime.jar,gs://.../iceberg-gcp-bundle.jar` 替代 `spark.jars.packages`，可消除启动时 Maven 解析、降低冷启动与外部依赖风险。当前仓库未实现该优化。
- `private_ip_google_access` 只覆盖 Google API，不覆盖 Maven Central 等公网域名；公网依赖要么走 Cloud NAT，要么走内网仓库。

### 4.6 日志、指标与可观测

**查看批次状态与日志**：

```bash
# 列出最近批次
gcloud dataproc batches list --region="${REGION}" --limit=10

# 查看某个批次详情（state / stateMessage / runtimeInfo / 诊断输出路径等）
gcloud dataproc batches describe <BATCH_ID> --region="${REGION}"

# Cloud Logging：driver / executor 日志（仓库 operations.md 使用的过滤条件）
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50

# 按批次的脚本日志关键字检索（应用层前缀）
gcloud logging read 'resource.type="dataproc_batch" AND textPayload:"[bronze-to-iceberg]"' --limit=50
```

- 批次状态（`state`）常见值：`PENDING` → `RUNNING` → `SUCCEEDED` / `FAILED` / `CANCELLED`。`stateMessage` 往往包含失败原因摘要。
- `runtimeInfo.diagnosticOutputUri`（若存在）指向 Driver 输出（如 `gs://...` 下的日志），便于在批次结束后做根因分析；具体字段随服务版本可能变化，以 `describe` 实际输出为准。
- **Workflows 日志**：`gcloud workflows executions describe <EXECUTION_ID> --workflow=... --location=...` 可看到每一步的 state、参数与错误；`raise op.error` 会把 Dataproc 的错误对象写入执行结果。
- **Spark UI / History Server**：Serverless batch 默认不提供长期可访问的 Spark UI；排障时可从日志中的事件日志/诊断输出分析，或部署 **Persistent History Server（PHS）**（一个常驻 Dataproc 集群，通用能力），在 batch 中通过 `environmentConfig.peripheralsConfig.sparkHistoryServerConfig.dataprocCluster` 关联，从而保留 Spark UI 供事后分析。本仓库未部署 PHS。
- **关键指标**：批次耗时（创建 → SUCCEEDED）、输入文件数、读取字节数、输出行数、输出文件数（通过 Iceberg `files` 元数据表）、作业失败率、估算 DCU 用量（`describe`/API 中的 usage 信息，若可用）。

### 4.7 配额、启动延迟、自动扩缩与 Shuffle

- **配额（Quotas）**：Dataproc Serverless 对区域内的并发批次、DCU 用量、vCPU 等有配额限制；配额不足时提交/运行会失败或被限流。生产上应监控配额使用率并提前申请提升。
- **启动延迟**：包含调度、容器/资源准备、Maven 解析 jar、Python 环境初始化等；冷启动通常几十秒到几分钟。优化手段：减少 jar 依赖解析（预置 jar）、精简初始化逻辑、缩小窗口内输入量、避免在 Driver 做大量 `listStatus`。
- **自动扩缩（Autoscaling）**：服务根据运行中的 Stage 动态调整 Executor 数量与规格；你无需维护集群。可通过 Spark 配置影响并行度/分区（如 `spark.sql.shuffle.partitions`、`spark.default.parallelism`），但并非所有 Spark 配置都被 Serverless 允许或生效，具体以官方「Batch properties」文档为准。
- **Shuffle**：Serverless 使用托管的远端 Shuffle 服务（Shuffle storage），按量计费；shuffle 量越大，成本与耗时越高。减少 shuffle（广播小表、预聚合、谓词下推、避免不必要的 `repartition`/`orderBy`）是 Serverless 上最有效的优化方向。

### 4.8 成本模型

| 计费维度 | 说明 | 优化方向 |
| --- | --- | --- |
| DCU 用量 | 计算资源打包计量（`milliDcuSeconds` 一类单位），按批次运行时间累计 | 缩短运行时间：减少 shuffle、控制输入文件数、避免全表 `count()`、按需选择回看窗口 |
| Shuffle 存储 | Shuffle 数据在远端存储的 GB·秒级用量 | 减少 shuffle 数据量、避免不必要宽依赖、过滤后再 join |
| GCS 存储与操作 | bronze/warehouse 存储、生命周期降冷、请求次数 | 生命周期（已有 Nearline/Coldline）、减少小文件（`rewrite_data_files`）、合并元数据 |
| BigLake / 网络等 | catalog API 调用、出网流量等 | 减少无谓元数据调用、内网依赖仓库 |

> 具体单价随区域变化，请以官方定价页为准。工程上建议：为项目设置预算告警；在测试环境定期查看 batch 的估算用量；把「每日累计 DCU 秒」和「输出文件数」作为成本与健康的领先指标。

**成本—性能取舍直觉**：

- 增加 `spark.sql.shuffle.partitions` → 更多并行但更多小任务/元数据开销；
- 频繁触发 `rewrite_data_files` → 读性能好、写成本上升；间隔过长 → 查询慢、合并成本一次变高；
- lookback 窗口越大 → 越能容忍迟到、但每次扫描更多 bronze 文件；
- 全表 `count()`（仓库当前在 MERGE 后执行）→ 大表时代价显著，建议改为快照 summary 指标或去掉。

### 4.9 安全、限制与已知约束

**安全最佳实践（本仓库已落实或部分落实）**：

- 每个组件独立最小权限服务账号，无静态密钥（运行时通过服务账号 ADC 认证，[docs/security.md](../../../docs/security.md)）。
- bucket 开启 Uniform Bucket-Level Access、Public Access Prevention enforced、版本化（[infra/storage.tf](../../../infra/storage.tf)）。
- 依赖锁定与 CVE 治理：Iceberg jar 版本集中在 Terraform 变量，升级前在沙箱验证（[docs/security.md](../../../docs/security.md) §2.3）。
- 建议进一步：`VPC Service Controls` 边界、CMEK、按前缀收紧 bucket IAM、启用数据访问审计日志（见 [docs/security.md](../../../docs/security.md) §6）。

**已知限制与注意事项**：

- **存储过程支持依目录而定**：BigLake REST Catalog 对 `rewrite_data_files`、`expire_snapshots` 等过程的支持情况需实测；若不支持，维护作业会以非零退出码失败（[iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) 文档字符串已明确提示）。
- **Serverless 不支持任意集群级定制**：无法像自建集群那样安装系统包、运行任意 init action 或常驻服务；需要时改用 Dataproc Cluster 或自定义容器（通用能力，需核对官方支持）。
- **Python 依赖**：主 Python 文件及其本地导入模块需随包发布（可用 `--py-files` / 归档上传到 GCS）；本仓库两个批处理脚本仅依赖 PySpark 标准库，直接上传单个 `.py` 即可。
- **冷启动与交互性**：不适合需要毫秒/秒级交互查询的场景（交互查询考虑 ClickHouse、BigQuery 或 Dataproc Cluster）。
- **network 配置未在仓库 workflow 中显式固定**：见 §4.5。
- **仓库已知限制**：[README 已知限制](../../../README.md) 指出仓库未在真实 GCP 项目执行过 `terraform apply` / `helm install`，首次部署需验证 BigLake catalog 创建命令与存储过程支持；本课所有实验均假设基础设施已部署且 `make bootstrap` 已成功。

### 4.10 本章小结

- Serverless Batch 用「提交一次、按需运行、用完即停」替代常驻集群，适合周期批处理；代价是冷启动与定制受限。
- 提交请求三要素：`pysparkBatch`（代码与参数）、`runtimeConfig`（版本与 properties）、`environmentConfig`（运行时 SA 等）。
- IAM 链条：Scheduler → Workflows → Dataproc API → runtime SA；每一跳都需要 `roles/iam.serviceAccountUser`。
- 网络：默认网络 vs 自定义子网；`private_ip_google_access` 负责 Google API，Maven 依赖需要 Cloud NAT 或预置 jar。
- 排障入口：`gcloud dataproc batches describe`、Cloud Logging `resource.type="dataproc_batch"`、Workflows 执行详情。

---

## §5 GCP 编排：Cloud Scheduler + Cloud Workflows + Terraform

### 5.1 编排全景：一个工作流、两个调度

[infra/orchestration.tf](../../../infra/orchestration.tf) 定义了三个资源：

| 资源 | Terraform 名称 | 实际名称（默认 `environment=dev`） | 作用 |
| --- | --- | --- | --- |
| Workflow | `google_workflows_workflow.spark_batch` | `lakehouse-dev-spark-batch` | 通用批处理提交与轮询（[submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)） |
| Scheduler | `google_cloud_scheduler_job.daily_batch` | `lakehouse-dev-daily-batch` | 每日 UTC 02:15（`15 2 * * *`）触发 `bronze_to_iceberg.py` |
| Scheduler | `google_cloud_scheduler_job.weekly_maintenance` | `lakehouse-dev-iceberg-maintenance` | 每周日 UTC 03:00（`0 3 * * 0`）触发 `iceberg_maintenance.py` |

Workflow 名称通过 [infra/outputs.tf](../../../infra/outputs.tf) 的 `workflow_name` 输出；`Makefile` 中 `WORKFLOW_NAME := lakehouse-$(ENVIRONMENT)-spark-batch` 必须与之保持一致（手工运行 `make batch-run` 依赖此命名约定）。

```mermaid
flowchart LR
    subgraph TF["Terraform locals（orchestration.tf）"]
        BP["batch_properties<br/>spark.jars.packages / catalog.*"]
        BA["batch_args / maintenance_args"]
        J1["batch_workflow_args（JSON 字符串）"]
        J2["maintenance_workflow_args（JSON 字符串）"]
    end
    subgraph SCH["Cloud Scheduler（UTC）"]
        D["daily-batch<br/>15 2 * * *"]
        W["iceberg-maintenance<br/>0 3 * * 0"]
    end
    subgraph WF["google_workflows_workflow.spark_batch"]
        Y["submit_batch.yaml<br/>main(params:[args])"]
    end
    J1 --> D
    J2 --> W
    D -->|"POST /executions<br/>body={argument: (JSON 字符串)}"| Y
    W -->|"POST /executions<br/>body={argument: (JSON 字符串)}"| Y
    MK["Makefile: make batch-run / maintenance-run<br/>gcloud workflows run --data=JSON 对象"] --> Y
    BP --> J1
    BP --> J2
    BA --> J1
    BA --> J2
    Y --> DP["Dataproc Serverless Batch"]
```

### 5.2 `submit_batch.yaml` 逐段解析

完整文件（[infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)）：

```yaml
main:
  params: [args]
  steps:
    - init:
        assign:
          - project_id: ${args.project_id}
          - region: ${args.region}
          - runtime_version: ${args.runtime_version}
          - runtime_service_account: ${args.runtime_service_account}
          - main_python_file_uri: ${args.main_python_file_uri}
          - batch_args: ${default(args.batch_args, [])}
          - properties: ${default(args.properties, {})}
    - submit_batch:
        call: googleapis.dataproc.v1.projects.locations.batches.create
        args:
          parent: ${"projects/" + project_id + "/locations/" + region}
          body:
            pysparkBatch:
              mainPythonFileUri: ${main_python_file_uri}
              args: ${batch_args}
            runtimeConfig:
              version: ${runtime_version}
              properties: ${properties}
            environmentConfig:
              execution:
                serviceAccount: ${runtime_service_account}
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

| 步骤 | 语义 | 关键点 |
| --- | --- | --- |
| `main.params: [args]` | 声明入口接收一个名为 `args` 的参数（对象） | 由 API 的 `execution.argument` 或 `gcloud workflows run --data` 传入 |
| `init.assign` | 把参数解构成局部变量，并给出默认值 | `default(args.batch_args, [])`、`default(args.properties, {})` 让参数可缺省；必填项（project/region/script）缺失会在表达式求值时报错 |
| `submit_batch.call` | 调用 Workflows 内置的 Google API 连接器 `googleapis.dataproc.v1.projects.locations.batches.create` | `parent` 格式必须为 `projects/<p>/locations/<r>`；`result: operation` 保存返回的 long-running operation |
| `poll_operation` | 调用 `operations.get` 查询 operation 状态 | 存入 `op`；Batches API 创建返回的是 operation 资源，其 `name` 形如 `projects/.../locations/.../operations/<uuid>` |
| `is_done.switch` | 判断 `op.done` | 用 `default(op.done, false)` 防止字段缺失时表达式异常；`done=false` 跳到 `wait`，`done=true` 跳到 `check_error` |
| `wait` | `sys.sleep` 30 秒后回到 `poll_operation` | 固定 30s 轮询，平衡状态更新延迟与 API 调用次数；不消耗额外计算资源 |
| `check_error.switch` | 判断 `op.error` | `default(op.error, null) != null` 时 `raise: ${op.error}`，使工作流执行失败并携带 Dataproc 错误对象 |
| `succeeded.return` | 返回成功消息 | 返回字符串 `"Dataproc batch finished: <operation.name>"`，出现在 execution 的 `result` 中 |

**Workflows 语言要点**：

- **`${...}` 表达式**：Workflows 支持 Workflows 表达式语法（子集），可做字符串拼接、取字段、比较、函数调用（`default`、`len`、`map` 等）。表达式内不要写任意 Python。
- **`call` 连接器**：`googleapis.<service>.<version>.<resource>.<method>` 是 Workflows 内置的 Google API 连接器，使用**工作流的服务账号**认证；无需手写 OAuth。
- **`result` / `assign`**：`result` 保存调用返回值；`assign` 可保存多个变量或修改已有变量。
- **`switch`**：按条件跳转；每个 condition 有 `next`，也可用 `raise` 终止；无 `condition` 的 `next` 是默认分支。
- **`sys.sleep`**：标准库函数，等待指定秒数后继续；常与轮询循环配合。
- **错误处理（通用能力）**：Workflows 支持在 step 上配置 `try` / `except` 与 `retry`（如 `predicate`、`max_retries`、`backoff`）。当前 YAML **没有**为 `batches.create` / `operations.get` 配置 `retry`，瞬时 API 错误会让执行失败；如需更强韧性，可按官方语法补充重试策略。失败后的重跑由 Scheduler 重试（仅覆盖 HTTP 入队失败，见 §5.4）或人工 `make batch-run` / 重放执行完成。
- **循环上限/执行时长**：轮询循环本身运行在工作流引擎里，不占用 Dataproc 资源；Workflows 对执行时长、步骤数、并发执行数有配额。默认执行超时较长，但长时间作业（如小时级 backfill）应关注工作流超时与配额配置（通用能力）。

### 5.3 Cloud Scheduler：HTTP target、OAuth 与 base64 参数

以每日调度为例（[infra/orchestration.tf](../../../infra/orchestration.tf)）：

```hcl
resource "google_cloud_scheduler_job" "daily_batch" {
  name      = "${local.name_prefix}-daily-batch"
  schedule  = var.batch_schedule        # 默认 "15 2 * * *"
  time_zone = "Etc/UTC"

  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/projects/${var.project_id}/locations/${var.region}/workflows/${google_workflows_workflow.spark_batch.name}/executions"
    headers     = { "Content-Type" = "application/json" }
    body = base64encode(jsonencode({
      argument = local.batch_workflow_args   # 注意：batch_workflow_args 本身是一个 JSON 字符串
    }))
    oauth_token {
      service_account_email = google_service_account.scheduler.email
    }
  }

  retry_config {
    retry_count          = 1
    max_retry_duration   = "300s"
    min_backoff_duration = "30s"
    max_backoff_duration = "120s"
  }
}
```

关键点：

1. **HTTP target**：Scheduler 直接调用 Workflows Executions API（`POST .../executions`）。请求体是 `{"argument": "<字符串>"}`，因为 Workflows API 的 `argument` 字段类型是 **string**（里面放 JSON 或 YAML 文本），而不是 JSON 对象。
2. **`base64encode`**：Cloud Scheduler 的 Terraform 要求 `body` 为 base64 编码；Scheduler 发送时自动解码为原始 JSON。
3. **OAuth token**：`oauth_token.service_account_email = lakehouse-scheduler@...`，Scheduler 以该 SA 身份获取 access token；因此 scheduler SA 需要 `roles/workflows.invoker`，以及（因为工作流绑定在 orchestrator SA 上）对 orchestrator 的 `roles/iam.serviceAccountUser`。
4. **`retry_config` 的真实含义**：它重试的是 **Scheduler 到 Workflows API 的 HTTP 请求**（例如 API 暂时不可用、网络错误），**不是**重试工作流或失败后的 Dataproc 批次。因此：
   - `executions.create` 一旦成功返回（返回 execution 资源），Scheduler 认为本次触发完成；工作流在后台继续运行，可能需要数分钟。
   - 如果工作流执行失败，Scheduler 不会自动再触发；需要靠「下一次调度 + 幂等 MERGE」或人工重跑/backfill（§8.3）。
5. **时区**：两个调度均为 `Etc/UTC`；`batch_schedule` 默认 `15 2 * * *` 即 UTC 02:15（北京时间 10:15），避开流式窗口与维护窗口（周日 UTC 03:00）。
6. **Cron 语义**：标准 5 段 cron（分 时 日 月 周），`0 3 * * 0` 表示每周日 03:00 UTC。

两个 Scheduler 的 `uri` 相同（同一个 workflow），差别仅在于 `body` 里的 `argument` 内容（一个指向 `bronze_to_iceberg.py`，另一个指向 `iceberg_maintenance.py`）与 `schedule`。

### 5.4 Terraform 装配：`batch_properties`、`batch_args`、`batch_workflow_args`

[infra/orchestration.tf](../../../infra/orchestration.tf) 的 `locals` 是整条链路的「参数单一来源」：

```hcl
locals {
  catalog_warehouse = "bl://projects/${var.project_id}/catalogs/${var.catalog_id}"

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

  common_batch_args = [
    "--catalog=${var.catalog_id}",
    "--warehouse=${local.catalog_warehouse}",
    "--project=${var.project_id}",
    "--table=${var.catalog_id}.silver.events",
  ]

  batch_args = concat(local.common_batch_args, [
    "--bronze-path=gs://${google_storage_bucket.lake.name}/bronze/events",
    "--lookback-hours=${var.batch_lookback_hours}",
  ])

  maintenance_args = concat(local.common_batch_args, [
    "--retain-days=${var.iceberg_retain_days}",
    "--retain-last-snapshots=${var.iceberg_retain_last_snapshots}",
  ])
}
```

| Terraform 构造 | 最终去向 | 对应脚本参数 / Spark 配置 |
| --- | --- | --- |
| `batch_properties["spark.jars.packages"]` | `runtimeConfig.properties` | 启动时下载 Iceberg runtime 与 GCP bundle jar |
| `batch_properties["spark.sql.extensions"]` | `runtimeConfig.properties` | 启用 Iceberg SQL 扩展/存储过程（`CALL`） |
| `batch_properties["spark.sql.defaultCatalog"]` | `runtimeConfig.properties` | 默认 catalog 为 `lakehouse` |
| `batch_properties["spark.sql.catalog.lakehouse*"]` | `runtimeConfig.properties` | REST catalog 类型、URI、warehouse、`GCSFileIO`、`x-goog-user-project` |
| `common_batch_args` | `batch_args`（两个作业共用） | `--catalog`、`--warehouse`、`--project`、`--table` |
| `batch_args` 追加项 | 每日作业 `pysparkBatch.args` | `--bronze-path`、`--lookback-hours` |
| `maintenance_args` 追加项 | 每周作业 `pysparkBatch.args` | `--retain-days`、`--retain-last-snapshots` |
| `batch_workflow_args = jsonencode({...})` | Scheduler body 的 `argument` | 传给 workflow 的 `args`（JSON 字符串） |
| `maintenance_workflow_args = jsonencode({...})` | 另一个 Scheduler 的 `body.argument` | 同上，脚本路径与参数不同 |

`batch_workflow_args` 的字段（两个作业结构相同）：`project_id`、`region`、`runtime_version`、`runtime_service_account`、`main_python_file_uri`、`batch_args`（列表）、`properties`（对象）。字段名必须与 `submit_batch.yaml` 中 `args.<field>` 一致，改字段名要两边同步。

> **注意**：`maintenance_args` 没有传 `--min-input-files` 与 `--target-file-size-bytes`，因此维护作业使用 `iceberg_maintenance.py` 的默认值（5 与 134217728 字节 = 128 MiB）；`--rest-uri` 两个作业也都使用脚本默认值。若要调整，需同时改 Terraform 的 `maintenance_args` 或脚本默认值。

### 5.5 手工运行：`make batch-run` 与 `gcloud workflows run --data`

`Makefile` 把同一份参数拼成 JSON：

```makefile
WORKFLOW_NAME := lakehouse-$(ENVIRONMENT)-spark-batch

WORKFLOW_COMMON := "project_id":"$(PROJECT_ID)","region":"$(REGION)","runtime_version":"2.3","runtime_service_account":"lakehouse-batch@$(PROJECT_ID).iam.gserviceaccount.com"
WORKFLOW_PROPERTIES := "spark.jars.packages":"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1", ...
BATCH_ARGS := "--catalog=$(CATALOG_ID)","--warehouse=bl://projects/$(PROJECT_ID)/catalogs/$(CATALOG_ID)","--project=$(PROJECT_ID)","--bronze-path=gs://$(BUCKET)/bronze/events","--table=$(CATALOG_ID).silver.events","--lookback-hours=24"
BATCH_WORKFLOW_DATA := {$(WORKFLOW_COMMON),"main_python_file_uri":"gs://$(BUCKET)/pipelines/bronze_to_iceberg.py","batch_args":[$(BATCH_ARGS)],"properties":{$(WORKFLOW_PROPERTIES)}}

batch-run: ## 手动触发一次每日批处理 workflow（bronze → Iceberg）
	gcloud workflows run $(WORKFLOW_NAME) --location=$(REGION) --project=$(PROJECT_ID) --data='$(BATCH_WORKFLOW_DATA)'
```

差异与注意点：

| 入口 | 传给工作流的参数形式 | 说明 |
| --- | --- | --- |
| Cloud Scheduler | `body.argument = "<JSON 字符串>"`（base64 编码） | Workflows API 要求 `argument` 是字符串；`batch_workflow_args` 在 Terraform 中已 `jsonencode` 为字符串 |
| `gcloud workflows run` | `--data='{"project_id":...}'`（直接传 JSON 对象） | gcloud 内部把 `--data` 作为 `argument` 字符串提交；这里**不要**再包一层 `{"argument": ...}` |

其他实用命令：

```bash
# 手工触发（等价于 make batch-run）
make batch-run
make maintenance-run

# 以指定的变量覆盖（Makefile 变量均可命令行覆盖）
make batch-run PROJECT_ID=my-proj REGION=asia-east1 ENVIRONMENT=dev BUCKET=my-proj-dev-lakehouse CATALOG_ID=lakehouse

# 列出/查看工作流执行
gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" --limit=5
gcloud workflows executions describe <EXECUTION_ID> --workflow=lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION"

# 也可以用 gcloud workflows run 并等待结果（前台阻塞直到执行结束）
gcloud workflows run lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" \
  --data="$(cat /tmp/batch-data.json)"
```

> `gcloud workflows run` 默认会等待执行完成（便于本地观察结果与错误）；退出码取决于执行是否成功。若想异步触发，可使用 `gcloud workflows executions create`/API 或直接把 Scheduler 当作触发器。具体子命令以本机 `gcloud workflows --help` 为准。

### 5.6 同一工作流如何复用于维护作业

复用点：

1. **Workflow 资源只创建一次**（`google_workflows_workflow.spark_batch`），两个 Scheduler 都指向同一个 `uri`；
2. **脚本与参数完全由 `argument` 决定**：`main_python_file_uri` 决定跑 `bronze_to_iceberg.py` 还是 `iceberg_maintenance.py`，`batch_args` 决定业务参数，`properties` 相同；
3. **运行时契约一致**：两者都需要 `runtimeConfig.properties` 中的 Iceberg catalog 配置与 `spark.sql.extensions`（维护脚本用 `CALL ...rewrite_data_files`、`CALL ...expire_snapshots`）。

这种「薄工作流 + 重参数」的设计让新增批处理作业（如未来 gold 层聚合）只需：新增脚本、发布到 `gs://<bucket>/pipelines/`、新增一组 args，并让新的 Scheduler 传入不同 `argument`——无需修改 `submit_batch.yaml`。

### 5.7 编排常见坑

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| 工作流报参数缺失 / null 表达式错误 | `--data` 字段名与 YAML 中 `args.<field>` 不一致，或 Scheduler body 包错层 | 对照 §5.5 表格；用 `gcloud workflows executions describe` 查看每步变量 |
| Scheduler 任务失败但工作流未创建 | Scheduler SA 缺 `workflows.invoker` 或对 orchestrator 缺 `serviceAccountUser` | 补 IAM（[infra/iam.tf](../../../infra/iam.tf)）后重试 |
| 工作流成功提交但 Dataproc 报权限错误 | orchestrator 缺 `dataproc.editor` / `serviceAccountUser`（对 batch SA），或 batch SA 缺 `biglake.editor` / `storage.objectAdmin` | 按 §4.4 逐项核对 |
| `make batch-run` 报找不到 workflow | `WORKFLOW_NAME` 与 Terraform 名称不一致（`lakehouse-<env>-spark-batch`）或 `REGION`/`PROJECT_ID` 不对 | 检查 Makefile 变量与 `gcloud workflows list --location` |
| 工作流执行一直 RUNNING | Dataproc 批次长时间运行或卡在 PENDING（配额/网络/Maven 下载） | `gcloud dataproc batches list/describe`、查看配额与 Cloud NAT |

---

## §6 仓库作业逐行精读

### 6.1 `bronze_to_iceberg.py` 全景

文件：[pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py)（约 140 行）。

输入 → 处理 → 输出：

```mermaid
sequenceDiagram
    autonumber
    participant M as main
    participant S as SparkSession
    participant FS as Hadoop FileSystem（JVM）
    participant GCS as GCS bronze
    participant T as Iceberg 表
    M->>M: parse_args() + 表名三段校验 / catalog 一致性校验
    M->>S: build_spark(args)
    M->>FS: Path(bronze_path).getFileSystem(conf)
    M->>FS: listStatus(path)
    FS-->>M: 过滤 mtime ∈ [start_ms, end_ms) 且 .parquet 的文件
    alt files 为空
        M->>M: print 后 return（不建表，批次成功）
    else 有文件
        M->>S: CREATE NAMESPACE IF NOT EXISTS / CREATE TABLE IF NOT EXISTS
        M->>GCS: spark.read.parquet(*files)
        M->>M: dedupe_batch(raw_df): row_number() over (event_id order by ts desc)
        M->>S: createOrReplaceTempView("staged_events")
        M->>T: MERGE INTO ... WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET * / WHEN NOT MATCHED THEN INSERT *
        T-->>M: 新快照提交完成
        M->>T: spark.table(table).count()
    end
    M->>S: finally: spark.stop()
```

**命令行参数表**（`parse_args`）：

| 参数 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `--catalog` | ✅ | — | Iceberg REST catalog 名（仓库默认 `lakehouse`） |
| `--warehouse` | ✅ | — | `bl://projects/<project>/catalogs/<catalog>` |
| `--project` | ✅ | — | GCP 项目 ID，用于 REST catalog 的 `x-goog-user-project` |
| `--bronze-path` | ✅ | — | `gs://<bucket>/bronze/events` |
| `--table` | ✅ | — | `<catalog>.<namespace>.<table>`，必须三段且 catalog 与 `--catalog` 一致 |
| `--rest-uri` | ❌ | `https://biglake.googleapis.com/iceberg/v1/restcatalog` | REST Catalog 端点 |
| `--lookback-hours` | ❌ | `24` | 回看窗口小时数 |

### 6.2 逐段代码解释

**(1) `build_spark(args)`：构建带 Iceberg REST Catalog 的 SparkSession**

```python
def build_spark(args) -> SparkSession:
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

- `spark.sql.catalog.lakehouse = org.apache.iceberg.spark.SparkCatalog`：把名为 `lakehouse` 的 Spark catalog 实现为 Iceberg 的 SparkCatalog。
- `.type = rest`：该 SparkCatalog 连接 REST Catalog。
- `.uri = https://biglake.googleapis.com/iceberg/v1/restcatalog`：BigLake 托管的 Iceberg REST 端点。
- `.warehouse = bl://projects/<project>/catalogs/<catalog>`：BigLake 的 warehouse 标识（`bl://` scheme，由 REST Catalog 解析为实际 GCS 位置）。仓库的 BigLake catalog default location 为 `gs://<bucket>/lakehouse`（见 [scripts/bootstrap.sh](../../../scripts/bootstrap.sh)）。
- `.io-impl = org.apache.iceberg.gcp.gcs.GCSFileIO`：用 Iceberg GCP bundle 提供的 `GCSFileIO` 读写 GCS（使用运行环境的服务账号凭据，不依赖 Hadoop connector 的密钥配置）。
- `.header.x-goog-user-project = <project>`：在 REST 请求头带上配额/计费项目，避免使用默认项目或缺失项目导致 403/配额错误。
- `spark.sql.defaultCatalog`：后续 SQL 可直接写 `silver.events`；但脚本的 SQL 都写全限定名 `lakehouse.silver.events`，更显式。
- 注意这里**没有**设置 `spark.jars.packages`（不能在运行时改）与 `spark.sql.extensions`（由提交参数注入，见 [infra/orchestration.tf](../../../infra/orchestration.tf)；MERGE 本身是 Spark SQL 语法，但 Iceberg 的扩展对 SQL 功能更完整）。
- `.getOrCreate()`：若当前 JVM 已有 SparkSession（如交互式环境）则复用，否则创建。Dataproc Serverless 每个 batch 是一个全新进程，正常会创建新 session。

**(2) `list_recent_parquet()`：通过 Hadoop FileSystem JVM 桥列文件**

```python
def list_recent_parquet(spark: SparkSession, path: str, start_ms: int, end_ms: int) -> list[str]:
    """列出修改时间落在 [start_ms, end_ms) 的 Parquet 文件。"""
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = fs_path.getFileSystem(hadoop_conf)

    files = []
    for status in fs.listStatus(fs_path):
        if not status.isFile():
            continue
        modified_ms = status.getModificationTime()
        name = status.getPath().getName()
        if start_ms <= modified_ms < end_ms and name.endswith(".parquet"):
            files.append(status.getPath().toString())
    return files
```

- `spark._jvm` / `spark._jsc.hadoopConfiguration()`：PySpark 通过 Py4J 访问 JVM，使用 Hadoop `Configuration`（GCS 由 `gcs-connector`/Hadoop 支持，Dataproc Serverless 镜像内置）。
- `Path(path).getFileSystem(conf)`：解析 `gs://` scheme 并得到 `FileSystem` 实例。
- `fs.listStatus(fs_path)`：**非递归**列出该目录的直接子项；Dataflow `WriteToParquet` 以 `gs://<bucket>/bronze/events/events` 为前缀写出文件（见 [ingest.py](../../../pipelines/streaming/ingest.py)），这些文件直接位于 `bronze/events/` 下，所以单层 `listStatus` 足够。如果未来改成按日期分目录（`bronze/events/dt=.../`），必须改为 `listFiles(..., recursive=True)` 或递归遍历。
- `status.isFile()`：跳过目录/前缀占位对象。
- `status.getModificationTime()`：对象修改时间（毫秒）；与 `[start_ms, end_ms)` 比较。
- `name.endswith(".parquet")`：只取 Parquet 文件，忽略可能存在的其他文件。
- 返回值是完整 `gs://...` 路径列表，后续直接传给 `spark.read.parquet(*files)`。
- **性能/规模提示**：在 Driver 上对单目录做 `listStatus` 是 O(文件数) 的 RPC；bronze 每 60 秒每 shard 一个文件，一天约 1440 个文件/shard，一周约 1 万个，尚可；数据量/文件数增长到百万级时，应考虑分桶/分区目录、清单文件，或改用 Spark SQL 读取带分区过滤的目录（通用优化）。
- **与 `spark.read.parquet(*files)` 配合**：显式传文件列表可避免读取整个目录；`*files` 在参数列表中展开为多个路径参数。

**(3) `ensure_table()`：幂等建库建表 DDL**

```python
def ensure_table(spark: SparkSession, catalog: str, namespace: str, qualified_table: str) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {qualified_table} (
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
        """
    )
```

- `CREATE NAMESPACE IF NOT EXISTS lakehouse.silver`：对应 catalog 下的 `silver` 命名空间（BigLake 中为 Iceberg namespace）。
- 列定义与上游 `EVENTS_SCHEMA` 一致，`NOT NULL` 强制非空（Iceberg v2 支持列级非空约束；写入 null 会失败——这是第一道数据质量保护）。
- `PARTITIONED BY (days(ts))`：按 `ts` 的天做隐藏分区（Iceberg partition transform `days`），不新增列；文件按天组织，查询带 `ts` 条件可分区裁剪。
- `'format-version' = '2'`：Iceberg v2（行级更新/删除、merge-on-read 能力、更完整的元数据）。
- `'write.format.default' = 'parquet'`、`'write.parquet.compression-codec' = 'zstd'`：Parquet + Zstd，压缩比高、读取快，与 bronze 一致。
- 幂等：`IF NOT EXISTS` 保证重复执行不报错；若表已存在但 schema 不同，不会自动演进（需要显式 `ALTER TABLE` 或 schema evolution）。

**(4) `dedupe_batch()`：批内去重**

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

- `select(...)`：显式投影 5 列，丢弃 Parquet 中可能存在的其他列（上游 schema 固定，但显式投影可防止多余列进入 MERGE 的 `INSERT *`/`UPDATE SET *` 导致列数不匹配）。
- `Window.partitionBy("event_id").orderBy(F.col("ts").desc())`：同一 `event_id` 聚集、按 `ts` 降序。
- `row_number()`：分区内编号 1..n；过滤 `_rn == 1` 即每组只保留最新。
- `drop("_rn")`：去掉辅助列，让输出 schema 与目标表一致。
- 常量列名 `event_id` / `ts` 与表 schema 绑定，若未来改列名需同步修改（可考虑常量或列存在校验）。

**(5) `main()`：主流程**

```python
def main(argv=None):
    args = parse_args(argv)

    table_parts = args.table.split(".")
    if len(table_parts) != 3:
        raise SystemExit(f"--table 必须是 <catalog>.<namespace>.<table>，当前为 {args.table}")
    catalog, namespace, _ = table_parts
    if catalog != args.catalog:
        raise SystemExit(f"--table 的 catalog ({catalog}) 与 --catalog ({args.catalog}) 不一致")

    spark = build_spark(args)
    spark.sparkContext.setLogLevel("WARN")

    try:
        now = datetime.now(timezone.utc)
        start_ms = int((now - timedelta(hours=args.lookback_hours)).timestamp() * 1000)
        end_ms = int((now + timedelta(minutes=5)).timestamp() * 1000)

        files = list_recent_parquet(spark, args.bronze_path.rstrip("/"), start_ms, end_ms)
        print(f"[bronze-to-iceberg] lookback files: {len(files)}", flush=True)
        if not files:
            return

        ensure_table(spark, catalog, namespace, args.table)

        raw_df = spark.read.parquet(*files)
        staged_df = dedupe_batch(raw_df)
        staged_df.createOrReplaceTempView("staged_events")

        # 只有来源记录更新（ts 不早于目标）才覆盖，避免并发/重跑把新数据回退成旧数据
        spark.sql(
            f"""
            MERGE INTO {args.table} AS target
            USING staged_events AS source
            ON target.event_id = source.event_id
            WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

        total = spark.table(args.table).count()
        print(f"[bronze-to-iceberg] merged into {args.table}, total rows: {total}", flush=True)
    finally:
        spark.stop()
```

逐行要点：

- **`raise SystemExit(...)`**：参数语义错误立即失败，不启动 Spark 资源；消息进入 driver 日志。
- **`now = datetime.now(timezone.utc)`**：使用 UTC，与 GCS mtime（毫秒时间戳）直接比较，不受运行机器时区影响。
- **`end_ms` 加 5 分钟**：容忍时钟偏差（§1.4）。
- **`args.bronze_path.rstrip("/")`**：去掉尾部斜杠，避免 Hadoop Path 处理尾斜杠差异。
- **`if not files: return`**：窗口内无新文件时**不建表**、不执行 MERGE，直接成功返回；注意 `finally` 仍会 `spark.stop()`。副作用是：如果系统刚部署且窗口内没有文件，`lakehouse.silver.events` 表不会被创建（首次建表需等有数据或手工创建）。
- **`spark.read.parquet(*files)`**：一次读取多个文件；Parquet schema 由 footer 推断，要求同目录文件 schema 一致（上游固定 schema 满足）。
- **`createOrReplaceTempView("staged_events")`**：注册临时视图（会话级），让 SQL `USING staged_events` 可引用 DataFrame。注意不是 global view，只在当前 session 有效。
- **MERGE 条件**：匹配键 `event_id`（全局唯一）；仅在 `source.ts >= target.ts` 时更新（相等也更新，结果幂等）；未匹配插入。`UPDATE SET *` 按列名把 source 的全部列写入 target；因为 source 已被 `select` 为 5 列且与 target 列名一致，映射正确。
- **`total = spark.table(args.table).count()`**：读取全表统计行数并打印。这是**每次运行的一次全表扫描**，大表时成本高、耗时；生产上可替换为读取 Iceberg 元数据（如 `snapshots` 表的 summary 或 `files` 表汇总 `record_count`），或直接删除。本仓库保留它是为了在实验/演示中直观确认数据已入表。
- **`finally: spark.stop()`**：无论成功失败都停止 SparkSession；在 Serverless 上也有助于批次及时退出。
- **执行顺序**：MERGE 是最后一步，前面全是读/转换（惰性），只有 `spark.sql(MERGE)` 与 `count()` 是 action。因此如果读取/去重逻辑有错，通常会在 MERGE 阶段暴露。

### 6.3 `iceberg_maintenance.py` 逐段精读

文件：[pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py)（约 90 行）。

**CLI 参数**：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--catalog`、`--warehouse`、`--project`、`--table` | 必填 | 同每日作业；同样校验表名三段与 catalog 一致性 |
| `--rest-uri` | REST Catalog 默认端点 | 同每日作业 |
| `--retain-days` | `7` | `expire_snapshots` 的 `older_than` 天数 |
| `--retain-last-snapshots` | `5` | 每个表至少保留的最近快照数 |
| `--min-input-files` | `5` | `rewrite_data_files` 只有当某分区/文件组内候选小文件数 ≥ 5 时才合并 |
| `--target-file-size-bytes` | `134217728`（128 MiB） | 合并后的目标文件大小 |

**Spark 会话**：`build_spark` 与每日作业相同，只改 `appName`；同样依赖提交参数中的 `spark.jars.packages` 与 `spark.sql.extensions`。

**主流程与存储过程**：

```python
qualified = f"{namespace}.{table_name}"   # 例如 silver.events
...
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

expire_sql = f"""
    CALL {catalog}.system.expire_snapshots(
        table => '{qualified}',
        older_than => TIMESTAMPADD(DAY, -{args.retain_days}, current_timestamp()),
        retain_last => {args.retain_last_snapshots}
    )
"""
expire_result = spark.sql(expire_sql).collect()
```

**`rewrite_data_files` 选项解释**：

| 选项 | 值（仓库） | 含义 |
| --- | --- | --- |
| `strategy` | `'binpack'` | 按文件大小把相邻小文件打包合并，不做排序重分布；适合流式写入产生的小文件 |
| `min-input-files` | 5（默认） | 文件组内少于 5 个候选文件就不重写，避免为合并 2 个小文件产生写放大 |
| `target-file-size-bytes` | 128 MiB（默认） | 每个输出文件的目标大小；太小→文件多，太大→并行度低/单文件读取慢 |
| `partial-progress.enabled` | `true` | 部分进度：每完成一组文件重写就提交一次，长任务失败时已完成的组不会白做 |
| `max-concurrent-file-group-rewrites` | `4` | 同时重写的文件组上限，控制并发与内存/对象存储压力 |

**`expire_snapshots` 参数解释**：

- `older_than => TIMESTAMPADD(DAY, -retain_days, current_timestamp())`：删除早于 7 天前的快照及其不再被引用的数据/元数据文件；
- `retain_last => 5`：无论多旧，至少保留最近 5 个快照，保证时间旅行与回滚窗口；
- 两个条件共同决定可删除快照集合（通常需同时满足「早于 older_than」且「不是最近 retain_last 个」）。

**结果输出与失败行为**：

- `spark.sql(...).collect()` 把过程返回的结果行拉回 Driver 并打印。过程返回列通常包含重写/删除的文件数、字节数、耗时等统计（具体列随 Iceberg 版本变化，以实际输出为准）。
- 仓库没有捕获 SQL 异常：若 REST Catalog 不支持某存储过程，`spark.sql` 抛异常 → 进程非零退出 → Dataproc 批次 FAILED → Workflows `raise op.error` → 调度失败。脚本 docstring 已说明这一行为与「先注释掉对应步骤单独执行」的临时处理方式。
- 两项操作**没有事务关联**：如果 `rewrite_data_files` 成功、`expire_snapshots` 失败，下一次重跑 `rewrite_data_files` 通常不会重复合并刚合并好的文件（binpack 检查文件大小与数量），而 `expire_snapshots` 幂等（没有可过期快照时无操作）。因此整体可安全重跑。

**对实验的提示**：在刚跑完一次 `batch-run` 的小数据集上，`rewrite_data_files` 可能返回「没有需要合并的文件组」（因为候选文件数 < 5 或文件已达目标大小），这是正常现象；`expire_snapshots` 也可能删除 0 个快照（因为所有快照都在 7 天内且不超过 5 个）。

### 6.4 上游契约：`pipelines/streaming/ingest.py` 的 bronze schema

上游（[pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py)）如何写 bronze：

- `ReadFromPubSub` 读取 `events-stream` 订阅；
- `ParseFn` 解析 JSON，合法事件走主输出，非法事件以 `{"error": ..., "raw": ...}` 写入 `gs://<bucket>/deadletter/events/`（JSONL，1 shard）；
- 合法事件按 `FixedWindows(bronze_window_seconds=60)` 分窗，`WriteToParquet` 写入：
  - `file_path_prefix = gs://<bucket>/bronze/events/events`
  - `schema = EVENTS_SCHEMA`（5 列，全部 `nullable=False`）
  - `file_name_suffix = .parquet`，`codec = zstd`，`num_shards = 1`（默认）
- 文件命名由 Beam 生成（含窗口信息），直接落在 `bronze/events/` 目录下，这就是批处理 `listStatus` 能看到的 `.parquet` 文件；
- 同一批事件还走 ClickHouse 分支（4s 窗口 + `GroupIntoBatches`，`insert_distributed_sync=1`）写入 `lakehouse.events`，与批处理链路并行。

**上下游契约表**：

| 列 | Pub/Sub JSON | bronze Parquet（PyArrow） | silver Iceberg | ClickHouse `events_local` |
| --- | --- | --- | --- | --- |
| `event_id` | 必填，≤256 | `string` NOT NULL | `STRING NOT NULL` | `String` |
| `event_type` | 必填，≤128 | `string` NOT NULL | `STRING NOT NULL` | `LowCardinality(String)` |
| `ts` | 必填；epoch 秒/毫秒或 ISO-8601（无时区按 UTC） | `timestamp[ms, UTC]` NOT NULL | `TIMESTAMP NOT NULL`，`days(ts)` 分区 | `DateTime64(3, 'UTC')` |
| `source` | 必填，≤64 | `string` NOT NULL | `STRING NOT NULL` | `LowCardinality(String)` |
| `payload` | 任意 JSON，≤1MB，统一压成紧凑字符串 | `string` NOT NULL | `STRING NOT NULL` | `String` |
| 去重语义 | — | 不去重（at-least-once） | 按 `event_id` 唯一，`ts` 最新 | `ReplacingMergeTree(ingested_at)`，查询用 `FINAL` |
| 分区/TTL | — | 平铺目录 + 生命周期降冷 | 按天分区 + 快照过期 | `toYYYYMM(ts)` 分区 + 90 天 TTL |

**契约变更流程**（例如新增列 `ingest_time`）：上游 `EVENTS_SCHEMA` 加列 → 批处理 `ensure_table` DDL 加列并执行 schema evolution（或新建表）→ `dedupe_batch` 的 `select` 显式列出新列 → ClickHouse DDL 加列 → 回归测试。任何一步遗漏都会导致 `INSERT *` 列数/列名不匹配或数据丢失。

### 6.5 `make bootstrap` 与 `make publish-batch`

[scripts/bootstrap.sh](../../../scripts/bootstrap.sh) 是幂等的一次性初始化脚本（由 `make bootstrap` 调用）：

1. **创建 BigLake Iceberg REST Catalog**：
   ```bash
   gcloud biglake iceberg catalogs create "${CATALOG_ID}" \
     --project "${PROJECT_ID}" \
     --catalog-type biglake \
     --default-location "gs://${BUCKET}/lakehouse" \
     --credential-mode vended-credentials
   ```
   已存在则跳过（grep `already exists`）；`vended-credentials` 模式下 catalog 向客户端下发访问 GCS 所需的临时凭据（依赖 batch SA 的 `biglake.editor` 权限）。
2. **生成 ClickHouse 读写密码 Secret 版本**（若尚无版本）：`python -c 'import secrets; print(secrets.token_urlsafe(24), end="")'` → `gcloud secrets versions add ...`。
3. **发布批处理脚本**：
   ```bash
   gcloud storage cp "${PIPELINES_DIR}/batch/bronze_to_iceberg.py" \
     "gs://${BUCKET}/pipelines/bronze_to_iceberg.py"
   gcloud storage cp "${PIPELINES_DIR}/batch/iceberg_maintenance.py" \
     "gs://${BUCKET}/pipelines/iceberg_maintenance.py"
   ```

`Makefile` 的 `publish-batch` 只做第 3 步，是日常代码更新的发布命令：

```makefile
publish-batch: ## 发布批处理与维护代码到 GCS
	gcloud storage cp pipelines/batch/bronze_to_iceberg.py gs://$(BUCKET)/pipelines/bronze_to_iceberg.py
	gcloud storage cp pipelines/batch/iceberg_maintenance.py gs://$(BUCKET)/pipelines/iceberg_maintenance.py
```

- **发布位置**与 Terraform 中的 `main_python_file_uri` 对应：`gs://<bucket>/pipelines/bronze_to_iceberg.py` / `iceberg_maintenance.py`。
- 发布即生效：下一次 Workflow/Scheduler 触发会读取新的脚本；正在运行或已创建的 batch 不受影响（其脚本已被 Driver 读取/缓存）。
- **回滚**：仓库无版本化脚本管理（GCS 桶开启版本化，可用 `gcloud storage cp gs://.../bronze_to_iceberg.py#<generation> ...` 取旧版本再发布）；建议生产上为脚本加版本号/前缀或依赖 git tag + CI 发布（通用改进）。
- **权限**：执行 `make bootstrap`/`publish-batch` 的人需要对 lake 桶有写入权限；orchestrator SA 只需要读（`storage.objectViewer`）以校验 `mainPythonFileUri`。

---

## §7 性能调优

### 7.1 文件大小与合并（Compaction）

**问题根源**：流式层每 60 秒写一个 bronze 文件；silver 表每次 MERGE 也会产生新的数据文件与删除文件（copy-on-write 模式会重写受影响文件）。文件数长期增长会导致：

- 查询规划与 `listFiles`/manifest 读取开销增大；
- 每个文件太小 → 读取并行度碎片化、压缩效率与 I/O 利用率下降；
- 元数据（manifest）膨胀。

**对策表**：

| 层 | 现状 | 优化 | 备注 |
| --- | --- | --- | --- |
| bronze | 60s 窗口小文件，按生命周期降冷 | 增大 `--bronze_window_seconds`（重启/更新 Dataflow）可减少文件数 | 见 [docs/operations.md](../../../docs/operations.md) §6 |
| silver | 每周 `rewrite_data_files`（binpack，目标 128MiB，`min-input-files=5`） | 数据量到 TB 级后可改为每日或按分区维护（`where` 选项仅处理指定分区） | 见 [iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) |
| silver 布局 | 未设置排序/聚簇 | `rewrite_data_files` 用 `strategy => 'sort'` + `sort_order`（按 `event_type, ts` 等）改善过滤与合并读取效率 | 通用能力，当前未实现 |
| 快照/元数据 | `expire_snapshots`（7 天 / 至少 5 个） | 按查询/回滚需求权衡保留策略；定期查看元数据表 | 见 §9.2 |

**检查文件健康状况的 Spark SQL（Iceberg 元数据表，通用能力）**：

```sql
-- 文件数量与平均大小
SELECT count(*) AS files, sum(record_count) AS rows,
       round(avg(file_size_in_bytes) / 1024 / 1024, 2) AS avg_mb,
       round(max(file_size_in_bytes) / 1024 / 1024, 2) AS max_mb
FROM lakehouse.silver.events.files;

-- 按分区查看
SELECT partition, record_count, file_count, total_data_file_size_in_bytes
FROM lakehouse.silver.events.partitions
ORDER BY record_count DESC;

-- 最近快照
SELECT snapshot_id, committed_at, operation, summary
FROM lakehouse.silver.events.snapshots
ORDER BY committed_at DESC
LIMIT 10;
```

### 7.2 分区裁剪（Partition Pruning）

- 表按 `days(ts)` 分区；查询/转换中带 `ts` 的范围条件（如 `WHERE ts >= '2026-12-01' AND ts < '2026-12-02'`）时，Iceberg 的 Spark 读取会在规划阶段裁剪掉不匹配分区，只读取相关文件。
- **避免在过滤列上包函数**：`WHERE date_format(ts, 'yyyy-MM-dd') = '2026-12-19'` 这类表达式可能阻止 Spark 把条件下推到 Iceberg 的 `days(ts)` 分区谓词；优先写成 `ts >= TIMESTAMP '2026-12-19 00:00:00' AND ts < TIMESTAMP '2026-12-20 00:00:00'`。
- 用 `EXPLAIN FORMATTED` / Spark 读取的 metrics 查看扫描文件数与字节数，确认裁剪生效。
- 仓库的 `MERGE INTO ... ON target.event_id = source.event_id` **没有分区过滤**，意味着每次 MERGE 都可能扫描整个目标表（或按 join key 做动态裁剪），这是当前设计的成本热点之一（见 §9.3）。

### 7.3 数据布局与排序

- **排序**（`sort` 重写）让同一分区内相近的 `event_type` / `ts` 连续存储，提升 Parquet 列统计过滤与压缩率；代价是一次全量 shuffle+排序（Serverless 上更耗 shuffle）。
- **Z-order / 多维聚簇**：Iceberg 支持 `zorder` 排序（通用能力）；本仓库未配置。
- **分区键选择**：`days(ts)` 适合按时间查询和生命周期管理；若查询常按 `event_type` 过滤且基数适中，可考虑额外 `bucket(event_type, N)` 分区或排序，但会增加小分区数量，需权衡。

### 7.4 Shuffle 与并行度调优

| 配置 | 默认（Serverless/runtime） | 调优建议 |
| --- | --- | --- |
| `spark.sql.shuffle.partitions` | 通常 200（runtime 可能不同） | 数据量小可降到 16–64，减少小任务与元数据开销；数据量大或倾斜时保持较多分区并依赖 AQE 合并 |
| `spark.default.parallelism` | 由资源/分区决定 | 主要影响 RDD API；DataFrame 以 `shuffle.partitions` 为主 |
| `spark.sql.adaptive.enabled` | `true`（Spark 4.0） | 保持开启；排查问题时可用于对比 |
| `spark.sql.adaptive.coalescePartitions.enabled` | `true` | 保持开启，自动合并小分区 |
| `spark.sql.adaptive.skewJoin.enabled` | `true` | 保持开启；倾斜严重时调 `skewedPartitionFactor` / `skewedPartitionThresholdInBytes` |
| `spark.sql.files.maxPartitionBytes` | 128MB | 输入文件切分上限；并行度不足时可调小 |
| `spark.sql.files.openCostInBytes` | 4MB | 小文件打开成本；bronze 文件多时帮助合并小分片 |

> Serverless 允许设置一部分 Spark 属性，但不是全部生效；具体白名单/限制以官方「Batch properties」文档为准。以上调优建议需在真实数据上实验验证。

### 7.5 Serverless 上的 Executor 规格与动态分配

- 使用 Serverless 时 Executor 规格和数量由服务自动管理，**不需要也无法像集群那样精细指定**；重点放在数据与 SQL 层面。
- 通用能力（若使用 Dataproc 集群或需要影响 Serverless 行为）：动态分配相关配置 `spark.dynamicAllocation.enabled`、`minExecutors`/`maxExecutors`、`shuffleTracking`；Serverless 中通常由服务接管，属性可能被忽略。
- 小作业注意：文件数很少时，默认 200 个 shuffle 分区可能产生 200 个空任务，适当调低 `spark.sql.shuffle.partitions` 可减少启动/调度开销。

### 7.6 Join 与数据倾斜调优

- **小表广播**：当 join 的一侧是维表（如 `source` 映射、白名单）时，使用 `F.broadcast(small_df)` 避免大表 shuffle；注意阈值，广播表过大会 OOM（§3.4）。
- **倾斜检测**：Spark UI 的 Stage 页面看 Task 时长分布（max 远大于 median → 倾斜）；或看 Iceberg 输出文件大小是否极不均匀；日志中 AQE skew join 处理事件。
- **加盐 / 热点拆分**：热点 key 会拖慢整个 Stage；最稳妥是业务层减少热点（如 `event_id` 不应高频重复；本仓库按 `event_id` 去重，通常分布均匀）。
- **MERGE 的 join 倾斜**：如果目标表某些 `event_id` 文件集中或源数据热点，MERGE 的 join 阶段可能倾斜；AQE 可缓解；也可通过分区/排序让目标表在 `event_id` 上更均匀（需谨慎设计）。

### 7.7 迭代式剖析流程（Profiling Loop）

```mermaid
flowchart LR
    P["定位瓶颈<br/>Spark UI / 日志 / 元数据表"] --> H["提出假设<br/>shuffle? skew? 小文件? 冷启动?"]
    H --> E["小范围实验<br/>改一个参数或一段 SQL"]
    E --> M["度量<br/>耗时 / DCU / 扫描字节 / 输出文件数 / 行数"]
    M --> D{"达到 SLA 与成本目标?"}
    D -->|"否"| P
    D -->|"是"| R["固化到 Terraform / 脚本并回归"]
```

**迭代工具**：

1. **Spark UI（via PHS）**：看 Stage 的 Task 数、Shuffle Read/Write 字节、Spill、GC 时间、Task 时长分布；在 Serverless 上需启用 Persistent History Server（§4.6，通用能力）才能在运行后查看。
2. **日志**：Driver 日志的 Spark 启动时间、文件读取时间（`lookback files: N`）、MERGE 与 count 耗时（可通过在脚本中打印时间戳补充；仓库当前未打印耗时）。
3. **Iceberg 元数据表**：`files`、`partitions`、`snapshots`（§7.1 的 SQL），看文件数、平均文件大小、每个分区的数据分布。
4. **Cloud Logging / Monitoring**：批次失败率、持续时间、配额使用情况。
5. **对照实验**：每次只改一个变量（如只调 `spark.sql.shuffle.partitions`），记录输入规模与耗时，避免一次改多项无法归因。

### 7.8 调优检查清单

- [ ] 输入：`lookback files` 数量是否异常增长？是否可以靠增大 bronze 窗口或清理旧文件减少？
- [ ] 读取：是否只读需要的列（避免 `SELECT *` 进 MERGE 前的多余宽列）？Parquet 谓词下推是否生效？
- [ ] 去重：`event_id` 是否倾斜？窗口排序字节是否大？
- [ ] MERGE：目标表是否过大导致全表 join？是否可改为按分区覆盖或先按时间/分区缩小范围？
- [ ] 输出：MERGE 后文件数是否持续增长？维护任务是否按时运行？
- [ ] 配置：`spark.sql.shuffle.partitions` 是否匹配数据量？AQE 是否开启（默认开）？
- [ ] 代码：是否有多余的 action（如 MERGE 后的全表 `count()`）、`collect()` 到 Driver？
- [ ] 成本：单次批次的 DCU 用量与耗时是否在预算内？是否可降低频率（如 bronze 增量很小时跳过）？

---

## §8 生产运维

### 8.1 调度、SLA 与运行预期

| 作业 | 触发（UTC） | 预计运行时间（小数据量） | 关键产出 | 失败影响 |
| --- | --- | --- | --- | --- |
| 每日入湖 `bronze_to_iceberg.py` | 每天 02:15 | 冷启动 1–3 分钟 + 计算（秒～分钟级） | `lakehouse.silver.events` 更新 | 当天新事件未进入 silver（bronze 数据不丢，可重跑补齐） |
| 每周维护 `iceberg_maintenance.py` | 每周日 03:00 | 冷启动 + rewrite/expire 时间（视文件量） | 小文件合并、快照过期 | 表读取变慢、元数据与存储增长；不影响正确性 |

**SLA 定义建议**：

- **新鲜度**：silver 最新事件的 `ts` / 最新快照 `committed_at` 与当前时间差 ≤ 调度周期 + 容错（如每天 02:15 调度、允许多跑 1 小时 → 数据在 03:15 UTC 前可用）。
- **成功率**：过去 7 天 Workflow 执行成功率 ≥ 99%（或连续失败次数 = 0）。
- **完整性**：bronze 与 silver 的对账（按天统计 distinct `event_id` 数，允许 silver 旧于某分区时告警）。
- **时效告警**：若某天批次失败，下一次调度仍会覆盖最近 24 小时；若连续失败超过 lookback 窗口（24h），会真正丢批（需要回填解决），因此 **连续失败 1 次即应告警**。

### 8.2 失败分类与 Runbook

```mermaid
flowchart TD
    F["批处理 / 维护失败"] --> W{"定位入口"}
    W -->|"Workflow 执行 FAILED"| D["gcloud workflows executions describe<br/>查看 steps 与 raise 的 op.error"]
    W -->|"Workflow 一直 RUNNING"| P["检查批次状态 / 配额 / 网络"]
    D --> L["gcloud dataproc batches describe + Cloud Logging"]
    L --> C{"日志关键字 / 现象"}
    C -->|"ClassNotFoundException / NoSuchMethodError / NoSuchFieldError"| J["jar 与 runtime / Spark / Scala 版本不匹配"]
    C -->|"PERMISSION_DENIED / 403 / insufficient permission"| I["IAM 或 x-goog-user-project 配置问题"]
    C -->|"Procedure not found / UnsupportedOperationException"| S["REST Catalog 不支持该存储过程"]
    C -->|"FileNotFoundException / 404 / AccessDenied on gs://"| G["脚本未发布 / bucket 权限 / 路径错误"]
    C -->|"MERGE 冲突 / CommitFailedException / ValidationException"| M["并发提交冲突，重试或错峰"]
    C -->|"Maven 下载超时 / UnknownHost / 启动超时"| N["出网受限：Cloud NAT 或预置 jar"]
    J --> FIX["修复并重新发布 / 重跑（幂等）"]
    I --> FIX
    G --> FIX
    M --> FIX
    N --> FIX
    S --> ALT["拆分步骤：先保留 expire_snapshots 或改用手工/其他方式"]
    P --> Q["检查配额与并发、查看 pending 原因"]
```

**详细 Runbook**：

| # | 现象 | 可能原因 | 诊断命令 | 处置 |
| --- | --- | --- | --- | --- |
| 1 | jar/版本不匹配：`ClassNotFoundException: org.apache.iceberg...`、`NoSuchMethodError`、`NoSuchFieldError` | runtime 与 `iceberg-spark-runtime-4.0_2.13:1.10.1` 不匹配；或升级 runtime 后漏改 Makefile/Terraform 中 jar 坐标；或 Maven 未下载成功 | `gcloud workflows executions describe ...`、`gcloud dataproc batches describe ...`、Cloud Logging 搜 `ClassNotFound`；核对 `infra/variables.tf` 与 `Makefile` 的坐标 | 按 §4.2 矩阵修正 runtime 与 jar 坐标；先 `make tf-apply`，再 `make batch-run` 验证；检查是否需重新 `publish-batch` |
| 2 | IAM / BigLake 错误：`PERMISSION_DENIED`、`403 biglake.googleapis.com`、`The caller does not have permission`、vended credentials 失败 | orchestrator 缺 `dataproc.editor` 或 `serviceAccountUser`；batch SA 缺 `biglake.editor` / `storage.objectAdmin` / `dataproc.worker`；未启用 `biglake.googleapis.com`；`header.x-goog-user-project` 项目与 catalog 项目不一致 | 对照 [infra/iam.tf](../../../infra/iam.tf) 与 [docs/security.md](../../../docs/security.md) §5；检查 [infra/main.tf](../../../infra/main.tf) API 列表；检查 Terraform 变量 `project_id` / `catalog_id` | 补齐缺失绑定；确认 batch SA 对 bucket 有对象管理权限；确认 API 已启用；用 `gcloud projects get-iam-policy` 审计 |
| 3 | GCS 读取失败：`FileNotFoundException`、`AccessDeniedException`、脚本路径 404 | 未执行 `make publish-batch` 或 `make bootstrap`；bucket 名/Makefile `BUCKET` 与 Terraform 输出不一致；对象被生命周期规则删除（注意 `temp/` 7 天删除规则不覆盖 `pipelines/`）；脚本路径前缀拼写错误 | `gcloud storage ls gs://$BUCKET/pipelines/`；`gcloud storage ls gs://$BUCKET/bronze/events/ \| head`；对比 `terraform -chdir=infra output workflow_name` | 重新 `make publish-batch`；核对 `PROJECT_ID`/`ENVIRONMENT`/`BUCKET`；确认 bucket 生命周期未误删 `pipelines/` |
| 4 | 存储过程不支持：`Procedure not found`、`UnsupportedOperationException`、`rewrite_data_files` 失败 | BigLake REST Catalog 当前不支持该存储过程或某选项 | 工作流错误 → batch 日志中的 SQL 异常栈；先用一个最小 ad-hoc batch 只跑单个 `CALL` 验证 | 临时拆分维护作业（只保留 `expire_snapshots`）、去掉不支持的选项，或改用其他方式（如 Spark 手写重写/换版本）；记录到升级验证清单 |
| 5 | MERGE 冲突 / 提交失败：`CommitFailedException`、`ValidationException: Cannot commit`、并发写冲突 | 每日作业与维护作业并发、或两次手工 `batch-run` 重叠、或同一表被其他作业同时 MERGE | Workflow 执行时间线、batch 列表时间 | 重试（幂等，通常下一次即成功）；避免并发触发同一表；维护窗口与每日作业错开（仓库默认 02:15 与周日 03:00） |
| 6 | Maven 依赖下载失败 / 冷启动超时 | 子网无公网出口且无 Cloud NAT；Maven Central 限流；jar 坐标不存在 | batch 日志搜 `Maven`、`UnknownHost`、`Could not resolve`；检查 Cloud NAT 与路由 | 确认 Cloud NAT 正常（[infra/network.tf](../../../infra/network.tf)）；校验 jar 坐标版本存在；长期方案：预置 jar 到 GCS 并使用 `spark.jars`（通用能力） |
| 7 | 批次 PENDING 很久 | 区域配额不足、并发批次上限、服务端资源紧张 | `gcloud dataproc batches describe` 的 `stateMessage`；检查配额页 | 等待重试、降低并发/错峰、申请配额提升 |
| 8 | 维护/每日作业被跳过（`lookback files: 0`） | 窗口内没有新 bronze 文件；上游 Dataflow 停止；lookback 太小 | `gcloud dataflow jobs list`；`gcloud storage ls gs://$BUCKET/bronze/events/`；查看执行结果 | 恢复上游；必要时调大 `batch_lookback_hours` 或手工回填 |

### 8.3 重跑与回填（Backfill）策略

- **重跑（rerun）**：直接 `make batch-run` 或重放同参数的 Workflow 执行即可；MERGE 幂等，重复执行安全（总行数不变、数据不回退）。也可在 Cloud Console 对失败的 execution 使用「重放」或 `gcloud workflows executions` 相关命令。
- **窗口重算（回填最近 N 小时）**：`make batch-run` 中 `--lookback-hours` 硬编码为 24（Makefile `BATCH_ARGS`）。回填更久窗口时，有两种做法：

  **做法 A：手工 `gcloud workflows run`，构造自定义 JSON**（无需改代码）：

  ```bash
  gcloud workflows run "lakehouse-${ENVIRONMENT}-spark-batch" \
    --location="${REGION}" --project="${PROJECT_ID}" \
    --data="$(cat <<EOF
  {
    "project_id": "${PROJECT_ID}",
    "region": "${REGION}",
    "runtime_version": "2.3",
    "runtime_service_account": "lakehouse-batch@${PROJECT_ID}.iam.gserviceaccount.com",
    "main_python_file_uri": "gs://${BUCKET}/pipelines/bronze_to_iceberg.py",
    "batch_args": [
      "--catalog=lakehouse",
      "--warehouse=bl://projects/${PROJECT_ID}/catalogs/lakehouse",
      "--project=${PROJECT_ID}",
      "--bronze-path=gs://${BUCKET}/bronze/events",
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
      "spark.sql.catalog.lakehouse.warehouse": "bl://projects/${PROJECT_ID}/catalogs/lakehouse",
      "spark.sql.catalog.lakehouse.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
      "spark.sql.catalog.lakehouse.header.x-goog-user-project": "${PROJECT_ID}"
    }
  }
  EOF
  )"
  ```

  **做法 B：把 `properties` 与 args 放到脚本/CI 中生成**，或临时修改 Makefile 变量（不推荐长期硬编码不同值）。

- **回填限制（重要）**：仓库按 **GCS 文件 mtime** 选文件，而不是按事件时间分区。超过 N 天的旧 bronze 文件 mtime 早已超出任何 lookback 窗口，仅靠调大 `--lookback-hours` **无法**重算很久以前的数据。真正的历史回填需要：
  1. 写一个一次性 ad-hoc PySpark 脚本，直接 `spark.read.parquet("gs://<bucket>/bronze/events/")` 读取全部/指定文件（或按文件列表过滤事件时间），走同样的 `dedupe_batch` + `MERGE` 逻辑分批处理；
  2. 或把需要的旧文件复制到新前缀（新对象 mtime 为当前时间），再让现有作业回看新前缀（需改 `--bronze-path`），但会产生额外存储与复制成本；
  3. 回填前用 Iceberg 快照时间旅行确认当前状态，回填后核对按天 distinct `event_id` 数量。
- **回滚误写**：若发现错误数据已合并，`SELECT count(*) FROM lakehouse.silver.events WHERE ...` 定位后，优先修复上游并重跑正确数据；若需回到旧快照，可使用时间旅行查询 `SELECT * FROM lakehouse.silver.events VERSION AS OF <snapshot-id>` 检查，再用 `CALL lakehouse.system.rollback_to_snapshot(...)`（若 catalog 支持，通用能力；参考 [docs/operations.md](../../../docs/operations.md) §3）。注意回滚后需要重新应用之后的正确数据。

### 8.4 Lookback 调优

| `--lookback-hours` | 优点 | 缺点 | 适用场景 |
| --- | --- | --- | --- |
| 12 | 扫描文件少 | 容忍延迟小；夜间调度间隔若 > 12h 可能漏 | 上游稳定、严格准时 |
| **24（默认）** | 覆盖每日调度间一次重叠 + 一定迟到容差；与日调度匹配 | 窗口内约 2 次重复读取 | 默认推荐，与 `batch_schedule` 每日一次匹配 |
| 48–72 | 容忍上游延迟 / 调度偶发失败 | 每次扫描更多文件、去重与 MERGE 输入更大 | 上游偶有延迟、需要「失败一天仍自愈」 |
| 168 | 容忍一周内延迟与连续失败 | 扫描与计算成本显著上升，接近全量 | 临时回填/事故恢复（做完调回） |

调参步骤：统计上游到 bronze 的写入延迟分布（`ts` 与文件 mtime 差值，或 Dataflow 指标）→ 选择 ≥ 调度周期 + P99 延迟的窗口 → 在测试环境评估成本 → 通过 `infra/variables.tf` 的 `batch_lookback_hours` 或 Makefile 参数应用。

### 8.5 维护节奏与版本升级矩阵

**维护节奏**：

- **默认**：每周一次 `rewrite_data_files` + `expire_snapshots`，周日 UTC 03:00，避开每日 02:15 作业。
- **数据量增大后**：可改为每日（尤其每天 MERGE 产生大量新文件/删除文件时），或对大表按分区维护（`rewrite_data_files` 的 `where` 选项限制范围）。每次维护的耗时与 DCU 成本应纳入监控。
- **快照保留策略**：`iceberg_retain_days=7`、`iceberg_retain_last_snapshots=5` 决定了时间旅行/回滚窗口；若合规要求更久保留，调大 `retain_days`，代价是存储与元数据增长。不要将 `retain_last` 设为 0 或过小，否则失去回滚能力。

**版本升级矩阵**：

| 升级项 | 位置 | 必须同时检查 | 验证动作 |
| --- | --- | --- | --- |
| Dataproc runtime（如 2.3 → 新版本） | `infra/variables.tf` → `dataproc_runtime_version`；**同时** `Makefile` → `WORKFLOW_COMMON` 的 `"runtime_version"` | 新 runtime 的 Spark/Scala 版本；runtime 是否仍受支持 | `make tf-apply` → `make publish-batch` → `make batch-run` → `make maintenance-run` |
| Iceberg Spark runtime jar | `infra/variables.tf` → `iceberg_spark_runtime`；**同时** `Makefile` → `WORKFLOW_PROPERTIES` 的 `spark.jars.packages` | 产物名必须为 `iceberg-spark-runtime-<SparkMajor.Minor>_<Scala>:<version>`，与 runtime 的 Spark/Scala 匹配 | 沙箱跑每日 + 维护作业；验证 `MERGE` 与 `CALL` 存储过程；检查 catalog 协议兼容 |
| Iceberg GCP bundle | `infra/variables.tf` → `iceberg_gcp_bundle`；**同时** `Makefile` → `WORKFLOW_PROPERTIES` | 与 `iceberg_spark_runtime` 同版本（仓库均为 1.10.1） | 同上；重点验证 `GCSFileIO` 与认证 |
| 作业代码 | `pipelines/batch/*.py` | 与表 schema、参数（Terraform args）、上游契约一致 | `make publish-batch`；先测试环境后生产；保留旧脚本版本以便回滚 |
| 调度时间/窗口 | `infra/variables.tf` → `batch_schedule`、`weekly_maintenance_schedule`、`batch_lookback_hours` 等 | 与流式窗口、维护窗口不重叠；lookback ≥ 调度间隔 | `make tf-plan` 审阅 → `make tf-apply` |

> **重复配置风险**：`Makefile` 与 Terraform 各自维护了一份 runtime 版本与 jar 坐标。升级时务必两处同步，或者把 Makefile 改为从 `terraform output` / 环境变量读取，以避免漂移（推荐改进）。

### 8.6 CI / 测试策略

现有 CI（[.github/workflows/ci.yml](../../../.github/workflows/ci.yml)）包含：

- `python -m unittest discover -s tests -v`：现有 24 个用例（流式转换边界 + 脚本门禁，见 [tests/test_scripts.py](../../../tests/test_scripts.py)、[tests/test_transforms.py](../../../tests/test_transforms.py)）；
- `pip-audit -r pipelines/streaming/requirements.txt`：流式依赖 CVE 门禁；
- `terraform fmt -check -recursive infra` 与 `terraform validate`；
- `helm lint` / `helm template`（默认 + prod）与 `scripts/check-images.py`。

**建议补充的批处理测试层次**（通用改进，当前仓库未实现）：

| 层次 | 内容 | 工具/做法 |
| --- | --- | --- |
| 静态检查 | Python 语法/风格（ruff/flake8）、YAML lint（工作流）、Terraform fmt/validate（已有）、`python -m py_compile pipelines/batch/*.py` | CI step |
| 单元测试 | `dedupe_batch` 等纯转换函数在本地 Spark（`master=local[2]`）上验证去重、空输入、tie 行为 | PySpark 本地单测（§3.7），CI 需安装 `pyspark` 与 Java |
| 契约测试 | 上游 `EVENTS_SCHEMA` 列名/类型 与 `ensure_table` DDL、`dedupe_batch` select 列一致 | 纯 Python 断言或 schema 对比 |
| 集成/冒烟 | 在独立测试项目/表执行 `batch-run`、`maintenance-run`、ad-hoc 元数据查询 | 手工/定时 CI（需 GCP 凭据与成本控制），作为版本升级门禁 |
| 工作流校验 | 用 `gcloud workflows run`（测试环境）或检查 YAML 结构/参数名与 Terraform `jsonencode` 字段一致 | 测试环境冒烟 + 代码评审 |

### 8.7 可观测与告警

- **现状**：`infra/monitoring.tf` 仅创建了流式 DLQ 与订阅积压两条告警（见 [docs/operations.md](../../../docs/operations.md) §2）；**批处理失败暂无专门告警**，需通过 Workflows 执行列表/日志巡检发现。
- **建议补充（通用能力）**：
  - 基于 Cloud Logging 的日志告警：匹配 `resource.type="dataproc_batch" AND severity>=ERROR` 或工作流执行失败事件；
  - Cloud Monitoring 告警：Workflows 执行失败（如可用的 `workflows.googleapis.com/execution/...` 指标或基于日志的指标）、Dataproc 批次失败；
  - 新鲜度监控：定时查询 `lakehouse.silver.events` 最新 `ts` / 最新快照时间（可另建一个小批处理或使用 BigQuery/ClickHouse 查询告警），超过阈值未更新即告警；
  - 仪表盘：批次耗时、成功/失败数、输出文件数、DCU 估算用量。
- **日志保留与成本**：Cloud Logging 默认保留期有限；关键作业日志可通过日志路由器导出到 GCS/BigQuery 长期留存（按合规要求）。

### 8.8 容量与成本管理

- **配额**：关注区域级 Dataproc Serverless 并发批次与 DCU/vCPU 配额；为生产申请余量；对突发回填与日常作业设置错峰。
- **成本控制**：
  - 预算与告警（Billing Budgets）；
  - 监控每次 batch 的估算用量（`milliDcuSeconds`、`shuffleStorageGbSeconds` 等，视 API 输出）；
  - 减少 shuffle（广播、预聚合、过滤）是最直接的成本手段；
  - 控制输出文件数（维护任务）减少 GCS 请求与元数据开销；
  - 避免在大表上执行无意义的 `count()`（仓库当前在 MERGE 后有全表 count，是可选优化点）；
  - 非生产环境不需要时销毁 GCP 资源（注意 lake 桶 `force_destroy=false`，数据不会被误删）。
- **容量规划**：按「bronze 日增量 × 文件数」「silver 日增行数 × 单行大小 × 压缩比」「每日 MERGE 重写放大」估算 GCS 存储与每日 DCU；每季度复核维护窗口与 lookback 参数。

### 8.9 发布与回滚（批处理作业）

| 变更 | 发布步骤 | 回滚 |
| --- | --- | --- |
| 作业脚本 | 本地/CI 测试 → `make publish-batch`（覆盖 `gs://<bucket>/pipelines/*.py`） | 从 GCS 版本历史复制上一 generation 回原路径（`gcloud storage cp gs://<bucket>/pipelines/bronze_to_iceberg.py#<generation> pipelines/batch/...` 后再 `publish-batch`），或 `git checkout` 旧版本后重发 |
| Terraform（runtime / jar / 调度 / IAM） | 走 PR → `make tf-plan` 审阅 → `make tf-apply` | `git revert` 后重新 `make tf-plan`/`tf-apply`（注意 GCP 资源变更的不可逆项） |
| 仅改调度时间 | `terraform.tfvars` 改 `batch_schedule` / `weekly_maintenance_schedule` → `make tf-apply` | 改回并 apply |
| 数据错误 | 修复上游/代码 → 重跑（幂等）或按 §8.3 回填；必要时快照回滚 | 先时间旅行确认，再重跑正确数据 |

---

## §9 专家专题

### 9.1 Spark 内部机制再深入

**AQE 的 Query Stage（查询阶段）**：AQE 把物理计划按 shuffle 边界切分为多个 Query Stage，先执行上游 Stage 并收集每个分区大小，再在运行时决定下游计划。因此日志中常见 `AdaptiveSparkPlan isFinalPlan=false` → 执行后变为 `isFinalPlan=true`；同一个逻辑查询可能出现多个计划版本。

**DPP（Dynamic Partition Pruning，动态分区裁剪）**：在星型/雪花 join 中，一侧是事实表的分区列、另一侧是维表过滤结果时，DPP 先在运行时计算维表命中的分区值，再下推到事实表扫描，避免全分区扫描。默认开启（`spark.sql.optimizer.dynamicPartitionPruning.enabled=true`）。对本仓库的意义：MERGE 的 ON 条件是 `event_id` 而非分区列 `ts`，无法利用 `days(ts)` 分区做静态裁剪；若源数据带有时间范围，可在 MERGE 前按分区过滤目标表（通用优化思路），或改用按时间分区 + 分区级 overwrite。

**Whole-stage codegen 与 Tungsten**：把多个算子融合成一个 Java 方法，减少中间行物化；`EXPLAIN FORMATTED` 中可看到 `WholeStageCodegen` 节点。Tungsten 的 `UnsafeRow` 用堆外风格的二进制布局表示行，降低 GC 开销。Python UDF 会打断 codegen 并引入 Python↔JVM 序列化，应尽量用内置函数。

**内存管理与 spill**：Execution Memory 用于 join/sort/aggregate/shuffle 的临时缓冲；不足时先向 Storage Memory 借用，仍不足则 **spill 到磁盘**（Sort 的 `spark.shuffle.spill`、聚合的 `UnsafeExternalSorter` 溢写）。表现：Stage 页面 Spill (Memory)/(Disk) 很大、GC 时间长、任务变慢。应对：增大内存（Serverless 受限）、减少单分区数据（更多分区/过滤/预聚合）、避免超宽行/大对象、处理数据倾斜、减少 `collect`。

**GC**：长寿命缓存对象与大量短寿命 Shuffle 对象混合会导致老年代增长与 Full GC。减少缓存、使用序列化存储级别、避免 Driver 端大集合是通用手段。

### 9.2 Iceberg 写入路径、快照与并发

**表结构层次**：

```mermaid
flowchart TB
    META["metadata.json<br/>schema / partition spec / properties / snapshots 列表 / current snapshot 指针"] --> ML["manifest list（每个 snapshot 一份）"]
    ML --> MAN["manifest 文件（列出 data/delete 文件及其分区统计）"]
    MAN --> DATA["data files（Parquet）<br/>+ delete files（merge-on-read）"]
    DATA --> GCS[("GCS warehouse")]
```

**提交序列（乐观并发）**：

```mermaid
sequenceDiagram
    autonumber
    participant SP as Spark Driver（Iceberg）
    participant GCS as GCS Warehouse
    participant RC as BigLake REST Catalog
    SP->>RC: loadTable(lakehouse.ns.table)
    RC-->>SP: 当前 metadata 指针 + baseSnapshotId
    SP->>GCS: 写新 data files / delete files
    SP->>GCS: 写 manifest / manifest list
    SP->>RC: commitTable(requirements=baseSnapshotId, 新 metadata)
    alt 没有并发提交
        RC-->>SP: 提交成功，atomic 切换 current snapshot
    else 其他作业已更新表
        RC-->>SP: 冲突（409 / 校验失败）
        SP->>RC: 重新 loadTable 获取最新 metadata，重试提交（或重跑写操作）
    end
```

- **原子性来源**：catalog 端的原子指针切换（metadata.json 版本替换）。读者要么看到旧快照，要么看到新快照，不会看到半个文件。
- **乐观并发**：提交包含校验（如 `assertRefSnapshotId` / 当前快照不变），并发写同一表时一方成功、另一方冲突并可能重试。Iceberg 对不同操作有冲突解决规则（如追加通常可重试合并，OVERWRITE/MERGE 冲突可能失败），具体取决于 Spark 写入器与 catalog 实现；失败时重跑作业即可（仓库的幂等设计正是为此）。
- **快照与元数据表**：`snapshots`、`manifests`、`files`、`partitions`、`history`、`refs`、`metadata_log_entries`、`all_data_files` 等为只读元数据表，用于审计、调优与对账（§7.1、§10 Lab 4）。
- **时间旅行与回滚**：查询 `SELECT ... FROM table VERSION AS OF <snapshot-id>` 或 `TIMESTAMP AS OF '<ts>'`（通用能力）；`CALL catalog.system.rollback_to_snapshot(table => ..., snapshot_id => ...)`（若 catalog 支持）。
- **过期（expire_snapshots）**：删除旧快照元数据及不再被任何保留快照引用的文件；保留最近 N 个与较新的天数窗口内快照；删除文件是物理的（GCS 对象删除），因此保留策略是数据安全与成本的关键权衡。

### 9.3 MERGE 的物理计划与改写策略

**逻辑到物理**：`MERGE INTO target USING source ON target.event_id = source.event_id WHEN MATCHED ... UPDATE ... WHEN NOT MATCHED ... INSERT` 在 Spark 中是一个行级 DML 逻辑计划；对 Iceberg v2 表，Iceberg 的 Spark 扩展/原生实现将其转为：

1. 读取目标表相关 data files（按满足 ON 条件可能用到的列/分区裁剪）；
2. 与 source 做 full outer / 适当 join 得到 matched / not-matched（按 ON + condition）分类；
3. 对匹配的目标文件执行重写（copy-on-write，默认）：应用更新/删除；
4. 对未匹配源行写入新 data files；
5. 生成新 manifest 并通过 catalog 原子提交新快照。

**COW vs MOR**：

| 模式 | 配置（通用能力） | 行为 | 适用 |
| --- | --- | --- | --- |
| Copy-on-Write（默认） | `write.update.mode` / `write.merge.mode` / `write.delete.mode` = `copy-on-write` | 重写受影响数据文件，读路径快 | 读多写少、更新集中 |
| Merge-on-Read | 同上前提下设为 `merge-on-read`（v2，需 delete file 支持） | 写 delete 文件，读时合并，写更快读更慢；可配合维护合并 | 高频更新/大表小批量更新 |

仓库未显式配置，使用 Iceberg 默认（copy-on-write）。

**本仓库 MERGE 的成本特征**：

- ON 键是 `event_id`，不是分区列 `ts`；target 表按 `days(ts)` 分区 → **无法按分区裁剪** target 扫描，MERGE 会读取目标表的全部现有 data files（或依赖 Iceberg 的 join key 过滤与 Spark 优化）并与 source join；随着历史数据增长，MERGE 成本线性上升。
- source 是 24h 窗口内去重后的增量（相对小）；target 是全表 → 典型的「小源 × 大目标」join，若 target 过大可能倾向 SortMergeJoin / Skew。
- `WHEN MATCHED AND source.ts >= target.ts`：Spark 需要把 target 的 `ts` 与 source 的 `ts` 同时取到执行 join 后过滤；匹配但不满足条件的行不更新。
- `UPDATE SET *` 会重写所有列（copy-on-write 下重写文件，无法只改一列）；这是 Parquet 列式存储的正常代价。

**扩展优化方向（通用能力，按需评估）**：

1. **增量分区级合并**：先按 `ts` 日期过滤 target 与 source 的对应分区（若业务保证迟到不超过 lookback，且旧分区有更新时单独处理），把 MERGE 转成「按天分区 ± lookback 天」，显著减少 target 扫描。
2. **按 `event_id` 的桶分区或排序**：`PARTITIONED BY (bucket(event_id, N))` 或 sort 重写，使 join key 局部化；但会改变分区布局与维护方式，需谨慎迁移。
3. **Merge-on-Read**：若更新量大且读延迟要求可接受，MoR 写更快；配合定期 `rewrite_data_files` 与 position/equality delete 合并。
4. **两阶段 staging**：先把 source 写到一个临时 Iceberg 表（避免重复扫描 parquet），再执行 MERGE（代价：多一次写与提交）。
5. 若更新仅追加为主且不允许更新旧记录，可评估改为 append-only + 查询端 `QUALIFY`/去重视图（本仓库需要「更新为最新」，因此不适用）。

### 9.4 存储过程在 REST Catalog 上的执行模型

- Iceberg 的 Spark 存储过程（`CALL catalog.system.<proc>(...)`）由 Iceberg Spark 扩展（`IcebergSparkSessionExtensions`）注册，或者 Spark 4.0 中对部分过程原生支持（Spark 4.0 原生过程名**大小写敏感**，仓库脚本使用小写名称，安全）。
- 过程在 **Driver** 上运行：解析参数 → 规划 Spark 作业（读取 metadata、扫描/重写文件）→ 通过 catalog 提交。因此它同时受 Driver 内存、Executor 资源与 catalog API 能力约束。
- **REST Catalog 限制**：客户端通过 REST 接口加载表与提交（`loadTable`、`commitTable`）；过程依赖的某些能力（如重写后提交、扫描元数据表、特定选项）需要 catalog 实现支持。BigLake REST Catalog 的支持范围随版本变化，必须在目标环境实测；不支持时表现为 `Procedure not found` 或运行时异常（见 §8.2 #4）。
- **`partial-progress.enabled`**：每个文件组重写后提交一次，减少重试成本；代价是可能产生多个中间快照（`expire_snapshots` 会清理）。

### 9.5 多作业并发

- **同一张表的并发 MERGE**：乐观并发，冲突时一方失败重试；可能看到 `CommitFailedException`/校验失败。设计上应避免多个作业同时写同一张表；如需并行，可按分区拆分到不同作业（各自写不同分区）或串行化。
- **MERGE 与维护并发**：`rewrite_data_files` 重写文件与 MERGE 提交可能冲突（重写基于旧快照，提交时需校验）。仓库把维护放在周日 UTC 03:00、每日作业在 02:15，正常情况下错开；若每日作业超时拖到 03:00 之后则可能冲突——这也是 SLA 与调度间隔需要留足余量的原因。
- **读取不受影响**：Iceberg 快照隔离使查询始终读取某个完整快照，不会被并发提交阻塞（除非 catalog 元数据服务本身限流）。

### 9.6 成本—性能 Pareto 分析

| 杠杆 | 性能影响 | 成本影响 | 风险/注意 |
| --- | --- | --- | --- |
| 增大 lookback | 容忍迟到、减少漏数 | 扫描更多文件 → DCU 上升 | 太大会重复处理 |
| 提高 `shuffle.partitions` | 更多并行、减少单分区内存 | 更多任务开销、可能更多小文件 | AQE 会合并，过小/过大都不优 |
| 排序重写（sort） | 过滤/压缩更好 | 一次性高 shuffle 成本 | 大表成本高 |
| 更频繁维护（压缩） | 查询更快、文件更少 | 维护 DCU 上升 | 与写入冲突需错峰 |
| 更短快照保留 | 元数据更少 | 存储下降 | 失去回滚/时间旅行 |
| 预置 jar（替代 Maven） | 降低冷启动与外部依赖 | 需维护 GCS/仓库 | 版本升级流程变化 |
| Merge-on-Read | 写更快 | 读需要合并；需更多维护 | 特定查询可能变慢 |
| 去掉全表 `count()` | 每次运行更省时 | DCU 下降 | 需替代的对账指标 |
| 改用 BigQuery / 托管 SQL | 视查询模式 | 按扫描/存储计费不同 | 迁移与 Iceberg 交互需评估 |

**Pareto 思路**：先固定 SLA（如每日数据在 03:15 UTC 前可查、查询 P95 达标），在此约束下最小化 DCU/GCS 成本。通常「减少 shuffle、消除无谓全表扫描、控制文件数」同时改善性能与成本，是首先要做的；而「提高并行度、增加维护频率」往往是成本换性能。

### 9.7 Serverless vs Dataproc Cluster vs BigQuery

| 维度 | Dataproc Serverless（本仓库） | Dataproc Cluster | BigQuery（含 Iceberg 外部表/托管表） |
| --- | --- | --- | --- |
| 运维负担 | 最低（无集群） | 中（集群生命周期） | 最低（全托管 SQL） |
| 编程模型 | PySpark/Scala/Java/Spark SQL | 同左 + 集群定制 | SQL + UDF/脚本 |
| 启动延迟 | 冷启动几十秒～分钟 | 常驻则无 | 秒级起（查询） |
| Iceberg 写入/行级 DML | 完整（MERGE、存储过程，取决于 catalog） | 完整 | BigQuery 对 Iceberg 表的 DML 能力按官方支持矩阵 |
| 交互式/常驻服务 | 不适合 | 适合 | 适合查询 |
| 成本形态 | DCU 秒 + shuffle | 节点时长 + 管理费 | 扫描字节 / 槽 / 存储 |
| 典型场景 | 周期 ETL、维护任务 | 交互分析、自定义依赖、常驻服务 | 分析型 SQL、BI、湖仓联合查询 |

**选型建议**：本仓库的每日去重 MERGE + 每周维护属于典型「周期、无需常驻、依赖 PySpark + Iceberg 存储过程」的场景，Serverless 是合适选择；若未来大部分查询是 SQL，可评估 BigQuery 直接查询 BigLake/Iceberg 表，而批处理写入仍保留 Serverless（或迁移到 BigQuery 托管表，视 DML 与成本评估）。

### 9.8 专家自检清单

- [ ] 能画出 AQE 在 join/aggregate 场景如何改变物理计划，并解释 `isFinalPlan`。
- [ ] 能解释一次 MERGE 在 Iceberg 上产生了哪些文件（data/manifest/manifest list/metadata）以及快照如何原子切换。
- [ ] 知道 REST Catalog 的乐观并发校验与冲突重试，能说出一次 `CommitFailedException` 的根因排查顺序。
- [ ] 能说明为什么当前 MERGE 无法按 `days(ts)` 分区裁剪，以及两种降低扫描成本的方案。
- [ ] 能设计一次安全的历史回填方案，并说明为什么单靠调大 `--lookback-hours` 无法回填旧数据。

---

## §10 动手实验（7 个）

> **统一前提**：已完成 [README 快速开始](../../../README.md) 的步骤 0–1（`make tf-apply`、`make bootstrap`）并完成 `make pin-images`/`make helm-install`/`make ddl`/`make stream-deploy`（实验 1/4/5/7 需要流式层已向 bronze 写入数据）。命令在 bash/zsh（Cloud Shell 或 Linux/macOS）执行，Windows 请使用 WSL/Git Bash。每个实验都标注了**预期观察**与**常见问题**。
>
> 初始化环境变量（与 Makefile 默认命名一致）：

```bash
export PROJECT_ID="$(gcloud config get-value project)"
export REGION="asia-east1"
export ZONE="asia-east1-a"
export ENVIRONMENT="dev"
export BUCKET="${PROJECT_ID}-lakehouse-${ENVIRONMENT}"
export CATALOG_ID="lakehouse"
export WORKFLOW_NAME="lakehouse-${ENVIRONMENT}-spark-batch"
export BATCH_SA="lakehouse-batch@${PROJECT_ID}.iam.gserviceaccount.com"
```

### Lab 1：发布代码并触发每日批处理（`make publish-batch` + `make batch-run`）

**目的**：完成一次端到端 bronze → silver 入湖，理解发布与触发的关系。

**步骤**：

```bash
# 1) 确认基础设施与 catalog 就绪
gcloud storage ls "gs://${BUCKET}/bronze/" || echo "bronze 前缀尚不存在"
gcloud workflows list --location="${REGION}" --filter="name~${WORKFLOW_NAME}" --limit=5

# 2) 发布最新 PySpark 脚本到 gs://<bucket>/pipelines/
make publish-batch
gcloud storage ls "gs://${BUCKET}/pipelines/"

# 3) 如果还没有任何 bronze 数据，先发一条 smoke 事件并等待流式窗口落盘（约 60–90 秒）
make smoke
# 观察 bronze 目录出现 .parquet 文件（文件名含窗口信息）
gcloud storage ls "gs://${BUCKET}/bronze/events/" | tail -5

# 4) 手动触发每日批处理（前台等待工作流执行完成）
make batch-run
```

**预期观察**：

- `gcloud storage ls gs://${BUCKET}/pipelines/` 显示 `bronze_to_iceberg.py`、`iceberg_maintenance.py`。
- `make batch-run` 构造 `--data=...`（§5.5），触发 `lakehouse-dev-spark-batch` 执行并等待；成功时输出包含 `"result": "Dataproc batch finished: projects/.../locations/.../operations/..."`（字段名以 gcloud 实际输出为准），退出码 0。
- Dataproc driver 日志（Lab 3 查看）出现：
  - `[bronze-to-iceberg] lookback files: <N>`（N ≥ 1）
  - `[bronze-to-iceberg] merged into lakehouse.silver.events, total rows: <M>`
- 若窗口内没有文件：日志为 `lookback files: 0`，批次 SUCCEEDED，但表可能尚未创建（不会报错）。

**常见问题**：`PERMISSION_DENIED` → 检查 §4.4 IAM；`ClassNotFoundException` → 检查 §4.2/§8.2 #1；`workflow not found` → `make batch-run` 的 `WORKFLOW_NAME` 与 Terraform 名称需一致。

### Lab 2：跟踪工作流执行（`gcloud workflows executions list/describe`）

**目的**：学会从工作流执行详情定位到 Dataproc operation 与每一步状态。

**步骤**：

```bash
# 1) 列出最近执行（按时间倒序，取最新一条的 name 中的 ID）
gcloud workflows executions list "${WORKFLOW_NAME}" --location="${REGION}" --limit=5

# 2) 查看最近一次执行详情（将 <EXECUTION_ID> 替换为上一步输出的最后一段）
gcloud workflows executions describe "<EXECUTION_ID>" \
  --workflow="${WORKFLOW_NAME}" --location="${REGION}"

# 3) 查看完整 YAML/JSON（含 state、argument、result、error、steps）
gcloud workflows executions describe "<EXECUTION_ID>" \
  --workflow="${WORKFLOW_NAME}" --location="${REGION}" --format="yaml(state,argument,result,error,steps)"
```

**预期观察**：

- `state` 为 `SUCCEEDED`（成功）或 `FAILED`（失败），失败时 `error` 中出现 Dataproc 返回的错误对象（即 YAML 中 `raise: ${op.error}` 的效果）。
- `steps` 中可见 `init`、`submit_batch`、`poll_operation`、`is_done`、`wait`（多次）、`check_error`、`succeeded` 的执行记录与输出。
- `result` 为 `"Dataproc batch finished: <operation.name>"`；`argument` 为传入的完整 JSON 参数。
- 对比：`state=FAILED` 且 `error` 指向参数校验失败（如 Lab 6），可在 `steps` 看到 `submit_batch` 返回 operation、轮询到 done、`check_error` 抛出。

### Lab 3：列出 Dataproc 批次并查看日志

**目的**：掌握批次状态、描述信息与 Cloud Logging 日志检索。

**步骤**：

```bash
# 1) 列出最近批次
gcloud dataproc batches list --region="${REGION}" --limit=10

# 2) 取最新批次 ID（batches list 输出中的 NAME 最后一段）并查看详情
BATCH_ID="$(gcloud dataproc batches list --region="${REGION}" --limit=1 --format='value(name)' | awk -F/ '{print $NF}')"
echo "BATCH_ID=${BATCH_ID}"
gcloud dataproc batches describe "${BATCH_ID}" --region="${REGION}"

# 3) 查看 driver / executor 的错误日志
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --project="${PROJECT_ID}" --limit=50

# 4) 按脚本日志前缀检索本次作业的输出
gcloud logging read 'resource.type="dataproc_batch" AND textPayload:"[bronze-to-iceberg]"' \
  --project="${PROJECT_ID}" --limit=50 --format='value(timestamp,textPayload)'
```

**预期观察**：

- `describe` 显示 `state`（如 `SUCCEEDED`）、`createTime`、`runtimeConfig`、`environmentConfig` 等；若存在 `runtimeInfo`，关注 `diagnosticOutputUri` 与 usage 信息（字段随服务版本可能变化）。
- 日志中能看到 `lookback files: <N>`、`merged into ... total rows: ...`；失败时能看到 Python traceback、`ClassNotFoundException`、`PERMISSION_DENIED` 等。
- 如果日志检索为空：确认 `PROJECT_ID` 正确与日志保留期；Driver 日志量较小时可能只保留一段时间，建议失败后尽快查看。

### Lab 4：ad-hoc PySpark 提交 —— 查询 Iceberg 元数据/快照/文件表

**目的**：不通过常规作业，直接提交一个一次性 PySpark 脚本读取 `snapshots`、`files`、`partitions` 元数据表，理解 catalog 配置如何随 batch 注入。

**步骤**：

```bash
# 1) 在本地创建一个临时脚本（不加入仓库）
cat > /tmp/adhoc_iceberg_metadata.py <<'PY'
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("adhoc-iceberg-metadata").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
tbl = "lakehouse.silver.events"

print("=== snapshots ===", flush=True)
spark.sql(f"""
    SELECT snapshot_id, committed_at, operation, summary
    FROM {tbl}.snapshots ORDER BY committed_at DESC LIMIT 10
""").show(truncate=60)

print("=== files summary ===", flush=True)
spark.sql(f"""
    SELECT count(*) AS file_count,
           sum(record_count) AS total_records,
           round(avg(file_size_in_bytes) / 1024 / 1024, 2) AS avg_mb,
           round(max(file_size_in_bytes) / 1024 / 1024, 2) AS max_mb
    FROM {tbl}.files
""").show(truncate=False)

print("=== partitions ===", flush=True)
spark.sql(f"""
    SELECT partition, record_count, file_count
    FROM {tbl}.partitions ORDER BY record_count DESC LIMIT 20
""").show(truncate=60)

spark.stop()
PY

# 2) 发布到 GCS（Dataproc batch 的主文件必须可从 runtime SA 读取）
gcloud storage cp /tmp/adhoc_iceberg_metadata.py "gs://${BUCKET}/pipelines/adhoc_iceberg_metadata.py"

# 3) 组装 properties（逐个 --properties 传递，避免值内逗号冲突）
PROPS=(
  "spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1"
  "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
  "spark.sql.defaultCatalog=lakehouse"
  "spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog"
  "spark.sql.catalog.lakehouse.type=rest"
  "spark.sql.catalog.lakehouse.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog"
  "spark.sql.catalog.lakehouse.warehouse=bl://projects/${PROJECT_ID}/catalogs/lakehouse"
  "spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO"
  "spark.sql.catalog.lakehouse.header.x-goog-user-project=${PROJECT_ID}"
)
PROP_FLAGS=()
for p in "${PROPS[@]}"; do PROP_FLAGS+=(--properties="$p"); done

# 4) 提交 Dataproc Serverless batch
gcloud dataproc batches submit pyspark "gs://${BUCKET}/pipelines/adhoc_iceberg_metadata.py" \
  --region="${REGION}" --version="2.3" \
  --service-account="${BATCH_SA}" \
  "${PROP_FLAGS[@]}"
```

> 若你的 gcloud 版本提示 `--properties` 不接受重复参数，可改用自定义分隔符语法：`--properties="^|^spark.jars.packages=...,...|spark.sql.extensions=..."`（以 `gcloud dataproc batches submit pyspark --help` 为准）。

**预期观察**：

- 批次 SUCCEEDED；driver 输出三段表格：`snapshots` 至少 1 行（`operation` 可能是 `append`/`overwrite`/`delete` 等，取决于操作），`files summary` 显示文件数与平均大小（刚入湖时文件很小，符合 §7.1 所述需维护合并的判断），`partitions` 显示按天分区及行数。
- 如果没有数据/表不存在：检查 Lab 1 是否成功写入；若表不存在会提示 `Table or view not found`，先完成 Lab 1。
- 表名必须写全限定名 `lakehouse.silver.events`（`spark.sql.defaultCatalog` 设了默认库，但元数据表用全限定名最稳妥）。

### Lab 5：触发 Iceberg 维护（`make maintenance-run`）并验证效果

**目的**：执行 `rewrite_data_files` 与 `expire_snapshots`，理解返回结果与幂等性。

**步骤**：

```bash
# 1) 触发每周维护工作流（前台等待）
make maintenance-run

# 2) 查看最近执行状态
gcloud workflows executions list "${WORKFLOW_NAME}" --location="${REGION}" --limit=3

# 3) 查看维护批次日志中的两段输出
gcloud logging read 'resource.type="dataproc_batch" AND textPayload:"[maintenance]"' \
  --project="${PROJECT_ID}" --limit=50 --format='value(timestamp,textPayload)'

# 4) 可选：再次运行 Lab 4 的 ad-hoc 元数据脚本，对比 files/partitions 的变化
```

**预期观察**：

- 工作流成功；日志出现 `[maintenance] rewrite_data_files: [...]` 与 `[maintenance] expire_snapshots: [...]`，数组元素是过程返回的结果行（含重写/删除的文件数、字节数等，列名随 Iceberg 版本略有差异）。
- 在数据量很小（只有几个小文件）时，`rewrite_data_files` 可能返回空或 0 个重写文件（候选文件数未达 `min-input-files=5` 或文件数不足），`expire_snapshots` 可能删除 0 个快照（快照都在 7 天内/不超过 5 个）——这是**正常且符合设计**的。
- 多跑几次 `make maintenance-run`：幂等（没有可合并/可过期内容时无副作用）。
- 若失败且日志显示 `Procedure not found` / `UnsupportedOperationException`：参考 §8.2 #4，确认 BigLake REST Catalog 对该存储过程的支持情况。

### Lab 6：模拟失败与重跑幂等性验证

**目的**：观察失败如何通过 Workflow 传播，并验证 MERGE 重跑的结果一致性。

**步骤**：

```bash
# 1) 先记录当前 silver 行数（用 Lab 4 的 ad-hoc 方式，或直接看 Lab 1 日志中的 total rows）
#   这里用 make batch-run 两次并对比两次日志中的 total rows：
make batch-run
# 记录第一次输出的 total rows（从日志或 workflow result 中）
gcloud logging read 'resource.type="dataproc_batch" AND textPayload:"total rows"' \
  --project="${PROJECT_ID}" --limit=2 --format='value(textPayload)'

make batch-run
gcloud logging read 'resource.type="dataproc_batch" AND textPayload:"total rows"' \
  --project="${PROJECT_ID}" --limit=4 --format='value(textPayload)'
```

**模拟失败（不产生副作用）**：构造一个表名只有两段的参数，触发脚本参数校验失败：

```bash
# 2) 以自定义 data 触发工作流，故意传 --table=lakehouse.silver（缺少表名）
gcloud workflows run "${WORKFLOW_NAME}" \
  --location="${REGION}" --project="${PROJECT_ID}" \
  --data="$(cat <<EOF
{
  "project_id": "${PROJECT_ID}",
  "region": "${REGION}",
  "runtime_version": "2.3",
  "runtime_service_account": "${BATCH_SA}",
  "main_python_file_uri": "gs://${BUCKET}/pipelines/bronze_to_iceberg.py",
  "batch_args": [
    "--catalog=lakehouse",
    "--warehouse=bl://projects/${PROJECT_ID}/catalogs/lakehouse",
    "--project=${PROJECT_ID}",
    "--bronze-path=gs://${BUCKET}/bronze/events",
    "--table=lakehouse.silver",
    "--lookback-hours=24"
  ],
  "properties": {
    "spark.jars.packages": "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1",
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.defaultCatalog": "lakehouse",
    "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lakehouse.type": "rest",
    "spark.sql.catalog.lakehouse.uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
    "spark.sql.catalog.lakehouse.warehouse": "bl://projects/${PROJECT_ID}/catalogs/lakehouse",
    "spark.sql.catalog.lakehouse.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
    "spark.sql.catalog.lakehouse.header.x-goog-user-project": "${PROJECT_ID}"
  }
}
EOF
)"
```

**预期观察**：

- 失败实验：`gcloud workflows run` 返回非零退出码（或显示执行 FAILED）；`gcloud workflows executions describe <EXECUTION_ID> --workflow=... --location=...` 中 `state=FAILED`，`error` 包含 `--table 必须是 <catalog>.<namespace>.<table>，当前为 lakehouse.silver`；batch 列表中出现一个 FAILED 批次，driver 日志含 SystemExit/traceback；**silver 表未被修改**。
- 幂等实验：两次 `make batch-run` 都成功，日志中的 `total rows` 相同（输入窗口内若无新文件；若有新事件到达则第二次可能增加，这属于正常增量）。重复运行不会产生重复 `event_id` 行（可在 Lab 7 用 `count(*)` vs `count(DISTINCT event_id)` 验证）。
- 失败后修正（或用 `make batch-run` 正常重跑）即可恢复，无需人工清理半成品（Iceberg 原子提交 + MERGE 幂等）。

### Lab 7：在 Batch 中用 Spark SQL 检查数据与去重正确性

**目的**：用一次 Spark SQL batch 查询 silver 数据分布、主键唯一性、时间旅行，以及 bronze/silver 对账思路。

**步骤**：

```bash
# 1) 创建临时 SQL 检查脚本并发布
cat > /tmp/adhoc_verify_silver.py <<'PY'
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("adhoc-verify-silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
tbl = "lakehouse.silver.events"

print("=== total vs distinct event_id ===", flush=True)
spark.sql(f"""
    SELECT count(*) AS total_rows,
           count(DISTINCT event_id) AS distinct_event_ids
    FROM {tbl}
""").show()

print("=== rows per event_type ===", flush=True)
spark.sql(f"""
    SELECT event_type, count(*) AS rows, min(ts) AS min_ts, max(ts) AS max_ts
    FROM {tbl} GROUP BY event_type ORDER BY rows DESC LIMIT 20
""").show(truncate=False)

print("=== duplicate check (should be empty) ===", flush=True)
spark.sql(f"""
    SELECT event_id, count(*) AS c FROM {tbl}
    GROUP BY event_id HAVING count(*) > 1 LIMIT 20
""").show()

print("=== snapshot time travel (latest snapshot count) ===", flush=True)
snap = spark.sql(f"SELECT snapshot_id FROM {tbl}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()
if snap:
    sid = snap[0]["snapshot_id"]
    spark.sql(f"SELECT count(*) AS rows_at_latest_snapshot FROM {tbl} VERSION AS OF {sid}").show()

spark.stop()
PY

gcloud storage cp /tmp/adhoc_verify_silver.py "gs://${BUCKET}/pipelines/adhoc_verify_silver.py"

# 2) 复用 Lab 4 的 PROPS/PROP_FLAGS 提交
gcloud dataproc batches submit pyspark "gs://${BUCKET}/pipelines/adhoc_verify_silver.py" \
  --region="${REGION}" --version="2.3" \
  --service-account="${BATCH_SA}" \
  "${PROP_FLAGS[@]}"
```

**预期观察**：

- `total_rows == distinct_event_ids`（因为 MERGE 以 `event_id` 为唯一键，且去重后写入；若两者不等，说明存在并发/回填异常或绕过 MERGE 的写入）。
- `duplicate check` 输出空结果。
- 按 `event_type` 统计行数与时间范围，核对是否覆盖 smoke 事件及流式层已写入的事件。
- 时间旅行查询返回与当前表相同的行数（在无并发写入时）。
- **可选清理**：实验用 ad-hoc 脚本可保留在 `gs://<bucket>/pipelines/`（无副作用），也可删除：`gcloud storage rm gs://${BUCKET}/pipelines/adhoc_*.py`。

---

## §11 自测题与答案、速查表、术语表、官方链接

### 11.1 自测题（先答后看）

1. 为什么本仓库的每日批处理选择「lookback 窗口 + MERGE」而不是「记录上次处理到的文件水位」？
2. `list_recent_parquet` 为什么用 `mtime` 而不是 Parquet 文件中的 `ts` 列？如果改成按 `ts` 过滤会发生什么？
3. `dedupe_batch` 中 `row_number()` 与 `dropDuplicates(["event_id"])` 的区别是什么？在什么情况下可以用后者？
4. `MERGE INTO` 中 `WHEN MATCHED AND source.ts >= target.ts` 的作用是什么？去掉这个条件会有什么风险？
5. Spark 中哪些操作会触发 shuffle？列举至少 3 个，并说明 shuffle 为什么昂贵。
6. AQE 在运行时能做哪三类优化？它依赖什么信息？
7. Catalyst 优化器的主要阶段有哪些？为什么生产代码应尽量避免 Python UDF？
8. Driver 与 Executor 的分工是什么？`collect()` 和 `count()` 分别在哪儿执行、有什么风险？
9. Dataproc Serverless 的 `runtimeConfig` 与 `environmentConfig` 各承载什么？为什么 `spark.jars.packages` 不能只写在 `build_spark()` 里？
10. 画出/描述 `lakehouse-scheduler → lakehouse-orchestrator → lakehouse-batch` 的 IAM 链，以及每一跳需要什么角色。
11. Cloud Scheduler 的 `retry_config` 会重试失败的工作流执行吗？为什么？失败后的恢复策略是什么？
12. 为什么 `submit_batch.yaml` 里 `poll_operation` 要用 `default(op.done, false)`，而 `check_error` 要判断 `default(op.error, null) != null`？
13. `iceberg_maintenance.py` 的 `rewrite_data_files` 属于哪种 strategy？`min-input-files` 和 `target-file-size-bytes` 的作用是什么？在小数据集上为什么可能"没有效果"但仍是成功？
14. 什么情况下会出现 `CommitFailedException`？如何从架构上减少并发冲突？
15. 你要回填 30 天前的数据，直接把 `--lookback-hours` 改成 720 为什么不够？给出至少两种可行方案。
16. 计划把 runtime 从 2.3 升级到新版本，列出需要同步修改的文件/变量，以及验证步骤。

### 11.2 参考答案

1. 维护精确水位需要持久化状态并与文件命名/重试协议耦合，容易漏文件；lookback + 确定性 MERGE 无需外部水位，天然容忍延迟、重复与重跑，代价是窗口内重复读取。
2. `ts` 是事件发生时间，迟到事件的文件 mtime 新但 ts 旧；按事件时间切分会漏掉迟到补发数据。mtime 反映落盘时间，能把最近写入（含迟到）的文件都纳入窗口；mtime 窗口的代价是依赖对象修改时间且回填历史受限。
3. `row_number()` 按 `ts` 降序取每组最新，结果确定（除 tie）；`dropDuplicates` 只保证按列子集去重，保留哪一行不确定，且不比较时间。仅当重复行内容完全等价（任意一条均可）时才可用 `dropDuplicates`。
4. 保证目标表中已有的更新版本不会被更旧来源覆盖（例如乱序、重跑、源数据回退）；去掉后旧数据可能覆盖新数据，破坏「最新版本」语义。
5. 例：`groupBy().agg()`、非广播 `join`、`distinct()`、`orderBy()`、`Window.partitionBy` 未按分区键分布、`repartition()`。昂贵因为需序列化中间数据、写盘/网络传输、反序列化，并可能造成倾斜与小文件。
6. 合并小 shuffle 分区（coalesce partitions）、拆分倾斜 join 分区（skew join）、将 SortMergeJoin 转 BroadcastJoin（或转 shuffled hash join）；依赖各 Query Stage 完成后的实际分区大小统计。
7. 解析、分析（catalog 解析）、优化（谓词下推/列裁剪/分区裁剪等规则）、物理规划、代码生成。Python UDF 需要在 JVM 与 Python worker 间序列化数据并打断全阶段代码生成，通常显著慢于内置表达式。
8. Driver 执行用户 main、构建计划、调度任务、提交 Iceberg 事务；Executor 执行 Task 并行处理分区。`collect()` 把结果拉回 Driver（大结果会 OOM）；`count()` 是 action，全表 count 会触发扫描所有数据（仓库在 MERGE 后做了一次全表 count，大表上应优化掉或改用快照元数据）。
9. `runtimeConfig` 承载 runtime version 与 Spark properties（`spark.jars.packages`、`spark.sql.extensions`、catalog 配置等）；`environmentConfig` 承载执行环境（serviceAccount、网络等）。`spark.jars.packages` 必须在 SparkSession 创建前由启动参数注入才会下载/加载 jar，`build_spark()` 运行时代码已开始执行，此时再加该配置无效。
10. Scheduler SA（`lakehouse-scheduler`）需要 `roles/workflows.invoker` 调用 Executions API，并对 orchestrator SA 有 `roles/iam.serviceAccountUser`；orchestrator SA（`lakehouse-orchestrator`）需要 `roles/dataproc.editor` 提交/查询 batch、对 batch SA 的 `roles/iam.serviceAccountUser`（actAs）、以及对 bucket 的 `roles/storage.objectViewer` 校验 `mainPythonFileUri`；batch SA（`lakehouse-batch`）需要 `roles/dataproc.worker`、`roles/biglake.editor`、bucket `roles/storage.objectAdmin`。
11. 不会。`retry_config` 重试的是 Scheduler 对 Workflows API 的 HTTP 请求（入队失败），一旦 `executions.create` 成功返回，Scheduler 就完成了；工作流执行失败不会自动重放。恢复策略：下一次调度 + 幂等 MERGE 自愈（前提是失败未超过 lookback 窗口）、手工 `make batch-run` 重跑、或对失败的 execution 重放/自定义参数回填。
12. `op.done` 在未完成时可能为 `null`/缺失，`default(op.done, false)` 避免求值异常并安全进入等待；`op.error` 在成功时可能为 `null`/缺失，`default(op.error, null) != null` 才能正确判断「有错误」并 `raise`，否则直接进入成功分支。
13. `binpack`（按大小打包相邻小文件，不排序重分布）。`min-input-files=5`：候选文件组少于 5 个不重写，避免写放大；`target-file-size-bytes=128MiB`：合并后单文件目标大小。小数据集上可能因候选文件不足 5 个或文件数少而不产生重写，但仍正常返回成功（无错误），符合设计。
14. 同一张表被多个作业/多个提交并发写入时，乐观并发校验发现 base snapshot 已变，后提交者冲突。减少方法：串行化写同一表、按分区拆分作业、错开维护与每日作业时间、失败重试（幂等）。
15. 因为文件选择依据是 GCS 对象的 mtime，30 天前文件 mtime 早已在窗口外，调大 lookback 仍然选不到它们（只会多选最近 N 天内的所有文件）。方案：写 ad-hoc PySpark 脚本直接读取 `gs://<bucket>/bronze/events/` 全量或指定文件列表并按同样去重 + MERGE 分批写入；或把旧文件复制到新路径（获得新 mtime）再回看该前缀；或从 GCS 版本历史/备份恢复后重算。
16. 修改 `infra/variables.tf` 的 `dataproc_runtime_version`、`iceberg_spark_runtime`、`iceberg_gcp_bundle`，并同步 `Makefile` 的 `WORKFLOW_COMMON`（`runtime_version`）与 `WORKFLOW_PROPERTIES`（`spark.jars.packages` 的坐标，产物名需匹配新 Spark/Scala 版本）；然后 `make tf-plan`/`make tf-apply` → `make publish-batch` → 测试/预发环境执行 `make batch-run` 与 `make maintenance-run` → 检查日志、表元数据、存储过程可用性 → 生产发布。升级前确认新 runtime 受支持且 Iceberg 版本兼容。

### 11.3 速查表

**gcloud：Batch 与 Workflows**

```bash
# 提交每日作业（等价于 make batch-run 的底层 API）
gcloud dataproc batches submit pyspark gs://$BUCKET/pipelines/bronze_to_iceberg.py \
  --region=$REGION --version=2.3 --service-account=lakehouse-batch@$PROJECT_ID.iam.gserviceaccount.com \
  --properties=spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1 \
  --properties=spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --properties=spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \
  --properties=spark.sql.catalog.lakehouse.type=rest \
  --properties=spark.sql.catalog.lakehouse.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog \
  --properties=spark.sql.catalog.lakehouse.warehouse=bl://projects/$PROJECT_ID/catalogs/lakehouse \
  --properties=spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO \
  --properties=spark.sql.catalog.lakehouse.header.x-goog-user-project=$PROJECT_ID \
  -- --catalog=lakehouse --warehouse=bl://projects/$PROJECT_ID/catalogs/lakehouse \
     --project=$PROJECT_ID --bronze-path=gs://$BUCKET/bronze/events \
     --table=lakehouse.silver.events --lookback-hours=24

gcloud dataproc batches list --region=$REGION --limit=10
gcloud dataproc batches describe <BATCH_ID> --region=$REGION

gcloud workflows run lakehouse-$ENVIRONMENT-spark-batch --location=$REGION --data='<JSON>'
gcloud workflows executions list lakehouse-$ENVIRONMENT-spark-batch --location=$REGION --limit=5
gcloud workflows executions describe <EXECUTION_ID> --workflow=lakehouse-$ENVIRONMENT-spark-batch --location=$REGION
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50
```

**Spark SQL（Iceberg 表、维护、元数据）**

```sql
-- 表结构/分区
DESCRIBE TABLE lakehouse.silver.events;
SHOW TBLPROPERTIES lakehouse.silver.events;

-- 最近快照与文件
SELECT snapshot_id, committed_at, operation, summary
FROM lakehouse.silver.events.snapshots ORDER BY committed_at DESC LIMIT 10;

SELECT count(*) AS files, sum(record_count) AS rows,
       round(avg(file_size_in_bytes)/1024/1024, 2) AS avg_mb
FROM lakehouse.silver.events.files;

SELECT partition, record_count, file_count
FROM lakehouse.silver.events.partitions ORDER BY record_count DESC;

-- 时间旅行
SELECT * FROM lakehouse.silver.events VERSION AS OF <snapshot_id>;
SELECT * FROM lakehouse.silver.events TIMESTAMP AS OF '2026-12-19 00:00:00';

-- 维护（脚本中的调用）
CALL lakehouse.system.rewrite_data_files(
  table => 'silver.events', strategy => 'binpack',
  options => map('min-input-files','5','target-file-size-bytes','134217728')
);
CALL lakehouse.system.expire_snapshots(
  table => 'silver.events',
  older_than => TIMESTAMPADD(DAY, -7, current_timestamp()),
  retain_last => 5
);

-- 回滚（若 catalog 支持）
CALL lakehouse.system.rollback_to_snapshot(table => 'silver.events', snapshot_id => <snapshot_id>);

-- 去重核验
SELECT count(*) AS total, count(DISTINCT event_id) AS distinct_ids FROM lakehouse.silver.events;
```

**常用 Make 目标（[Makefile](../../../Makefile)）**

| 目标 | 作用 |
| --- | --- |
| `make bootstrap` | 创建 BigLake catalog、生成 Secret 版本、发布批处理脚本 |
| `make publish-batch` | 只发布两个 PySpark 脚本到 `gs://<bucket>/pipelines/` |
| `make batch-run` | 手工触发每日入湖 workflow（带 `BATCH_WORKFLOW_DATA`） |
| `make maintenance-run` | 手工触发每周维护 workflow（带 `MAINTENANCE_WORKFLOW_DATA`） |
| `make smoke` | 发送一条测试事件到 Pub/Sub |
| `make test` / `make lint` / `make cve` | 单测 / Terraform+Helm+镜像检查 / pip-audit |

### 11.4 术语表

| 术语 | 解释 |
| --- | --- |
| AQE（Adaptive Query Execution） | Spark 运行时根据统计信息动态调整物理计划的机制（合并分区、处理倾斜、优化 join 策略） |
| Batches API | Dataproc Serverless 的无状态作业提交 API（`projects.locations.batches`） |
| BigLake Metastore / REST Catalog | GCP 托管的 Iceberg REST Catalog 服务，元数据与凭据下发（vended credentials） |
| Binpack | Iceberg `rewrite_data_files` 策略之一：将小文件按大小打包合并，不排序 |
| Bronze / Silver / Gold | 湖仓分层：原始落盘 / 清洗去重 / 面向消费的聚合层 |
| Catalyst | Spark SQL 的查询优化器（规则 + 成本） |
| COW / MOR | Copy-on-Write（更新时重写数据文件）/ Merge-on-Read（写删除文件、读时合并） |
| DCU | Dataproc Compute Unit，Serverless 计算用量计量单位（按秒累计） |
| DAG | 有向无环图，Spark 表示计算依赖关系的图 |
| DPP | Dynamic Partition Pruning，运行时根据另一侧 join 结果裁剪分区扫描 |
| Driver / Executor | Spark 的控制进程 / 工作进程 |
| GCSFileIO | Iceberg GCP bundle 提供的 GCS FileIO 实现 |
| Idempotency（幂等） | 重复执行对最终结果没有额外影响的性质 |
| Lookback | 批处理回看 bronze 文件 mtime 的时间窗口 |
| MERGE INTO | 基于匹配条件的行级 upsert/更新/删除 SQL 语句 |
| Operation | Google API 的长时间运行操作（LRO），Batches API 返回 operation 供轮询 |
| PHS | Persistent History Server，用于保留 Spark UI/事件日志的常驻历史服务 |
| Runtime SA | Dataproc batch 运行时使用的服务账号（本仓库 `lakehouse-batch`） |
| Shuffle | Spark 宽依赖间的数据重分布（写盘 + 网络传输 + 读取） |
| Snapshot | Iceberg 表在某个时间点的一致状态；提交以快照为单位原子切换 |
| Vended credentials | BigLake REST Catalog 向客户端下发短期 GCS 访问凭据的模式 |
| Workflow | Cloud Workflows 定义的步骤编排（YAML），本仓库 `submit_batch.yaml` |

### 11.5 官方链接

> 说明：以下 Apache Spark 与 Apache Iceberg 文档链接已在线核验可访问（编撰时 `latest` 文档）；Google Cloud 文档站点在编撰环境的抓取受限、未能逐条在线打开验证，链接为官方文档常见规范路径，产品近期更名为 **Managed Service for Apache Spark**，若 `dataproc-serverless` 路径发生重定向，请在官方文档站搜索对应标题或使用 `cloud.google.com/managed-spark/docs` 下的同名页面。

**Apache Spark**

- Spark SQL 性能调优（AQE、join、分区）：https://spark.apache.org/docs/latest/sql-performance-tuning.html
- Spark 调优指南（内存、序列化、GC）：https://spark.apache.org/docs/latest/tuning.html
- Spark SQL 参考（含 MERGE INTO）：https://spark.apache.org/docs/latest/sql-ref.html
- MERGE INTO 语法：https://spark.apache.org/docs/latest/sql-ref-syntax-dml-merge-into.html
- Spark 配置项：https://spark.apache.org/docs/latest/configuration.html

**Google Cloud：Dataproc Serverless / Managed Service for Apache Spark**

- 概览：https://cloud.google.com/dataproc-serverless/docs/overview
- 提交 Spark 批处理作业（Batches）：https://cloud.google.com/dataproc-serverless/docs/guides/spark-batch
- Runtime 版本列表：https://cloud.google.com/dataproc-serverless/docs/guides/runtime-version-list
- Batch properties（Spark 属性）：https://cloud.google.com/dataproc-serverless/docs/guides/batch-properties
- 服务账号与 IAM：https://cloud.google.com/dataproc-serverless/docs/concepts/iam
- 定价：https://cloud.google.com/dataproc-serverless/pricing
- Batches REST API 参考：https://cloud.google.com/dataproc/docs/reference/rest/v1/projects.locations.batches
- 新品牌文档入口（Managed Service for Apache Spark）：https://cloud.google.com/managed-spark/docs/overview

**Apache Iceberg**

- Spark 存储过程（`rewrite_data_files`、`expire_snapshots` 等）：https://iceberg.apache.org/docs/latest/spark-procedures/
- Spark 写入（Write / MERGE / 模式）：https://iceberg.apache.org/docs/latest/spark-writes/
- Spark 配置（catalog / io-impl）：https://iceberg.apache.org/docs/latest/spark-configuration/
- Table maintenance 概览：https://iceberg.apache.org/docs/latest/maintenance/

**Google Cloud：BigLake / Lakehouse Iceberg**

- 配置 Iceberg REST Catalog 端点（Spark 配置示例）：https://cloud.google.com/lakehouse/docs/set-up-lakehouse-iceberg-rest-catalog

**Google Cloud：Cloud Workflows 与 Cloud Scheduler**

- Cloud Workflows 文档：https://cloud.google.com/workflows/docs
- Workflows 标准库（`sys.sleep` 等）：https://cloud.google.com/workflows/docs/reference/stdlib/overview
- `sys.sleep`：https://cloud.google.com/workflows/docs/reference/stdlib/sys/sleep
- Workflows Dataproc 连接器：https://cloud.google.com/workflows/docs/reference/googleapis/dataproc/v1/overview
- Cloud Scheduler 文档：https://cloud.google.com/scheduler/docs
- Scheduler HTTP target 认证（OAuth）：https://cloud.google.com/scheduler/docs/http-target-auth

**本仓库相关文档**

- [README](../../../README.md)（架构、数据契约、快速开始、已知限制）
- [生产运维手册](../../../docs/operations.md)（巡检、告警、备份恢复、故障 Playbook、成本）
- [安全与 CVE 治理](../../../docs/security.md)（IAM 矩阵、依赖治理、上线检查清单）

---

> **课程结束语**：批处理层的价值不在于「跑一次 Spark 作业」，而在于建立一套**可重复、可观测、可恢复**的数据收敛机制：以 bronze 事实源为锚点，以 lookback + 幂等 MERGE 消化不确定的到达时序，以托管 Serverless 与工作流降低运维成本，以 Iceberg 快照与维护任务保持表长期健康。读完本课后，建议你亲手完成 §10 的 7 个实验，并尝试把 §3.8 的质量门禁与 §7 的元数据巡检脚本加入自己的分支，作为下一步演进的起点。

