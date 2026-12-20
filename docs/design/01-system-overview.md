# 01 系统总体设计（System Overview）

本文档定义 Lakehouse 的业务目标、质量属性、边界与非目标，并用 C4 视图与运行时视图描述系统全貌。所有后续选型与建模决策都以本文档的约束为前提。

## 1. 业务背景与目标

平台面向需要“**大规模数据低成本存储 + 秒级实时可查 + 可重算的离线权威结果**”的业务场景。仓库内置的端到端生产实例是**跨境电商订单实时分析**，其典型诉求代表平台通用能力：

1. **实时经营看板**：最近 5 分钟支付 GMV、按国家/渠道拆分、订单漏斗、订单最新状态。
2. **订单状态追踪**：客服/风控按 `order_id` 查询最新状态与生命周期时间线。
3. **每日权威指标（Gold）**：按 `(metric_date, country, channel)` 产出 `orders_created / paid / cancelled / refunded / delivered`、支付金额、退款金额、买家数，供财务与运营次日对账。
4. **原始事件可回放**：上游口径变化或消费者 bug 时，能从 bronze 重建 silver / gold / ClickHouse。
5. **平台通用性**：订单只是事件的一种；任意符合事件契约的 `event_type` 都能走同一条实时与离线链路。

### 1.1 功能需求

| 编号 | 需求 | 落地位置 |
| --- | --- | --- |
| F1 | 接收上游事件（JSON 信封），校验字段与长度，坏消息隔离不阻塞主链路 | `pipelines/streaming/transforms.py`、`ingest.py` deadletter 分支 |
| F2 | 事件原始数据低成本持久化，供离线重算与审计 | GCS `bronze/events/` Parquet + Zstd，版本化 + 生命周期 |
| F3 | 事件秒级可查，支持按 `event_type` / 时间窗口 / 实体键查询 | ClickHouse `lakehouse.events` + 订单扩展表/物化视图 |
| F4 | bronze → silver 的增量、幂等、可重跑的批处理入湖 | `pipelines/batch/bronze_to_iceberg.py`，Iceberg `MERGE INTO` |
| F5 | silver → gold 的幂等聚合，产出每日经营指标 | 通用 Workflows 调度 PySpark；实例作业 `orders_gold.py` |
| F6 | Iceberg 表长期健康：合并小文件、清理过期快照 | `pipelines/batch/iceberg_maintenance.py` |
| F7 | 编排与定时：每日批处理、每周维护、手动触发与回刷 | Cloud Workflows `submit_batch.yaml` + Cloud Scheduler |
| F8 | 端到端验证与数据质量门禁 | `verify_e2e.sh`、Gold 空输入门禁、`tests/`、CI |
| F9 | 权限隔离：写入账号与只读账号分离，组件级服务账号 | `scripts/bootstrap.sh`、`charts/clickhouse`、`infra/iam.tf` |
| F10 | 可观测与告警：DLQ 有消息、流式订阅积压、ClickHouse 指标 | `infra/monitoring.tf`、PodMonitoring |

### 1.2 非功能需求（质量属性）

| 质量属性 | 目标（SLO/约束） | 设计手段 |
| --- | --- | --- |
| 实时性 | 事件产生到 ClickHouse 可查 P95 ≤ 15s，长尾 ≤ 120s | Pub/Sub + Dataflow 4s 窗口 + 2s 攒批 + `insert_distributed_sync=1`；监控 fresh lag |
| 正确性 | 任意重试/重放最终收敛一致；Gold 可重跑幂等 | 版本列语义（`ReplacingMergeTree`）、`MERGE` 条件更新、事件时间戳比较、只插入不原地更新 |
| 可用性 | 生产 ClickHouse 2 shard × 2 replica、Keeper 3；节点滚动一次一个 | 副本 + PDB `minAvailable: 2` + 反亲和/拓扑分布 + Keeper 多数派 |
| 可恢复性 | 实时层可丢可重建（真相在湖）；RPO ≤ 15 分钟（bronze 落盘窗口） | bronze 事实留存 + GCS 版本化；ClickHouse 90d TTL 可回灌；Iceberg 快照回滚 |
| 可扩展性 | TB～PB 湖存储、日增千万级事件、ClickHouse 水平扩 shard | 对象存储无限扩容；Dataflow 自动扩 worker；ClickHouse shard 扩展；Spark Serverless 弹性 |
| 成本效率 | 开发环境单节点可用；生产成本随数据温度与负载弹性变化 | 托管按量计费、Spot 通用节点、GCS 生命周期、ClickHouse TTL、iceberg 小文件治理、Gold 按需运行 |
| 安全性 | 无静态长期密钥；组件最小权限；供应链可控 | Workload Identity、Secret Manager、多 SA、私有节点 + ILB、私有网络出口 NAT、镜像 digest/扫描、pip-audit CI |
| 可运维性 | 无 7×24 值守的自建中间件；部署可重复、可回滚 | 托管服务优先；Terraform + Helm；一个工作流复用；文档化 Runbook |
| 可审计性 | 每个数据结果可追溯到事件与代码版本 | 事件 `event_id` + `ts` + bronze 原始留存 + Git 版本 + 镜像 digest |

### 1.3 明确的非目标（本阶段不做）

- **不追求端到端 exactly-once**：成本与复杂度高；采用 at-least-once + 幂等收敛。
- **不做跨区域双活/多区域强一致**：先单区域（默认 `asia-east1`）内高可用；跨区域 DR 属演进项。
- **不把 ClickHouse 当唯一事实源**：只做可重建的热服务层（TTL 90 天）。
- **不自建 Kafka / Airflow / Kubernetes Operator / 监控栈**：除非达到 [02-technology-selection.md](02-technology-selection.md) 中的重评阈值。
- **不承诺毫秒级流计算**：目标是秒级可查的运营分析，并非交易风控的毫秒决策。

## 2. C4 架构视图

### 2.1 Context（系统上下文）

```mermaid
flowchart TB
    subgraph Teams["使用方与上游"]
        U1["业务系统 / 订单服务 / CDC"]
        U2["数据分析师 / 运营看板"]
        U3["数据工程师 / SRE"]
        U4["财务对账（Gold）"]
    end

    subgraph Platform["GCP Lakehouse 平台"]
        LAKE["Lakehouse<br/>实时可查 + 开放湖存储 + 离线 Gold"]
    end

    subgraph Google["Google Cloud 托管与基础设施"]
        G1["GKE / ClickHouse"]
        G2["Pub/Sub / Dataflow"]
        G3["GCS / BigLake"]
        G4["Dataproc / Workflows / Scheduler"]
        G5["Secret Manager / IAM / Cloud Monitoring"]
    end

    U1 -->|"JSON 事件（at-least-once）"| LAKE
    LAKE -->|"秒级指标 / 状态查询"| U2
    U3 -->|"Terraform / Helm / SQL / Runbook"| LAKE
    LAKE -->|"每日权威指标（Iceberg Gold）"| U4
    LAKE --- G1
    LAKE --- G2
    LAKE --- G3
    LAKE --- G4
    LAKE --- G5
```

### 2.2 Container（容器/服务视图）

```mermaid
flowchart LR
    subgraph Producer["事件生产"]
        APP["业务服务 / Producer<br/>本地脚本或 GKE Deployment"]
    end

    subgraph Edge["接入与缓冲"]
        TOPIC["Pub/Sub Topic<br/>lakehouse-env-events-raw"]
        SUB["Pull 订阅 events-stream<br/>ordering=true, 保留 7 天"]
        DLQT["DLQ Topic + 订阅<br/>events-dlq / events-dlq-sub"]
        DLQSUB["DLQ 订阅"]
    end

    subgraph Stream["流处理层"]
        DF["Dataflow Streaming<br/>Beam 2.78.0"]
        PARSE["ParseFn 校验归一化"]
        BRONZE["Bronze 分支<br/>60s 固定窗口"]
        DEAD["Deadletter 分支<br/>JSONL"]
        CHB["ClickHouse 分支<br/>4s 窗口 + 64 分区键攒批"]
    end

    subgraph Storage["存储与元数据"]
        GCS["GCS Bucket<br/>bronze / deadletter / lakehouse / temp"]
        CAT["BigLake Iceberg REST Catalog"]
        ICE["Iceberg 表<br/>silver.events / gold.*"]
    end

    subgraph CH["ClickHouse on GKE"]
        KEEP["ClickHouse Keeper x3<br/>prod: 元数据协调"]
        SERVER["ClickHouse Server<br/>StatefulSet shard*replica"]
        MVT["本地表 + 物化视图<br/>events / orders / order_paid"]
        READER["只读账号 reader<br/>仪表盘 / 验证"]
        WRITER["写入账号 lakehouse"]
    end

    subgraph Batch["批处理与编排"]
        SCH["Cloud Scheduler<br/>daily-batch / weekly-maintenance"]
        WF["Cloud Workflows<br/>spark-batch"]
        DPS["Dataproc Serverless<br/>bronze→silver / maintenance / orders gold"]
    end

    subgraph Ops["平台治理"]
        TF["Terraform + Helm Chart"]
        IAM["服务账号 x6 + Workload Identity"]
        SM["Secret Manager"]
        MON["Cloud Monitoring<br/>DLQ / backlog / GMP PodMonitoring"]
    end

    TOPIC --> SUB
    TOPIC --> DLQT
    DLQT --> DLQSUB
    SUB -->|"ReadFromPubSub"| DF
    DF --> PARSE
    PARSE --> BRONZE -->|"WriteToParquet(Zstd)"| GCS
    PARSE --> DEAD -->|"WriteToText"| GCS
    PARSE --> CHB -->|"HTTP 8123 ILB 批量insert"| WRITER
    WRITER --> SERVER
    SERVER --- KEEP
    SERVER --> MVT
    MVT --> READER
    GCS -->|"bronze Parquet 增量读取"| DPS
    DPS <-->|"REST + vended credentials"| CAT
    CAT <--> ICE
    SCH --> WF -->|"batches.create + 轮询"| DPS
    DPS -->|"MERGE / rewrite / expire"| ICE
    TF -.-> CH
    TF -.-> Producer
    IAM -.-> DF
    IAM -.-> DPS
    IAM -.-> SERVER
    SM -.->|"写入密码"| DF
    DF -.-> MON
    SERVER -.->|"9363 /metrics"| MON
```

### 2.3 Component（核心组件职责）

| 组件 | 实现 | 核心职责 | 明确不做 |
| --- | --- | --- | --- |
| Producer（通用） | 业务应用 / `examples/orders-realtime/producer` | 产生符合契约的事件；批量、流控、ordering key、失败重试统计、优雅退出 | 不做状态计算、不写任何存储 |
| Pub/Sub | 托管 | 削峰、缓冲、at-least-once 投递、订阅端 ACK/重试、DLQ 路由 | 不做业务校验与转换 |
| Dataflow / Beam | `pipelines/streaming/ingest.py` | 字段校验归一化、坏消息侧输出、双写 bronze 与 ClickHouse | 不做跨事件聚合/状态机（订单状态由 ClickHouse MV 派生） |
| GCS | 托管 | 原始事件与 Iceberg 数据物理存储、版本化、生命周期分层 | 不提供事务/表语义（由 Iceberg 负责） |
| BigLake REST Catalog | 托管 | Iceberg 表元数据、快照、Schema/分区演进、凭证下发 | 不做计算 |
| Dataproc Serverless | `bronze_to_iceberg.py`、`iceberg_maintenance.py`、`orders_gold.py` | 增量入湖（幂等 MERGE）、小文件合并与快照过期、Gold 聚合 | 不常驻、不写 ClickHouse |
| Cloud Workflows | `infra/workflows/submit_batch.yaml` | 统一提交 Dataproc batch 并轮询到完成/失败；被多个调度与手动目标复用 | 不承载复杂业务逻辑（重逻辑在 PySpark） |
| Cloud Scheduler | `daily_batch` / `weekly_maintenance` | UTC 定时调用 Workflow API，带 OAuth 重试 | 不直接调 Dataproc |
| ClickHouse | 自研 Chart on GKE | 实时明细/状态查询、物化视图派生、只读查询服务 | 不做离线权威聚合、不作为长期事实源 |
| ClickHouse Keeper | 官方镜像 | 复制元数据协调、选主/队列/分布式 DDL | 不存业务数据 |
| Terraform | `infra/` | 声明式管理网络、GKE、GCS、Pub/Sub、IAM、Secret、Workflow、Scheduler、告警 | 不管理集群内业务资源（Helm 负责） |
| Helm Chart | `charts/clickhouse/` | 参数化部署 Keeper + ClickHouse（副本/分片/存储/网络/PDB/PodMonitoring） | 不安装 CRD/Operator |

## 3. 数据流全景

### 3.1 实时链路（秒级可查）

```mermaid
sequenceDiagram
    autonumber
    participant P as 生产者
    participant PS as Pub/Sub 订阅
    participant DF as Dataflow
    participant G as GCS bronze/deadletter
    participant CH as ClickHouse
    participant BI as 看板 / reader

    P->>PS: publish(JSON, ordering_key=order_id)
    loop 微批/持续消费
        PS-->>DF: 拉取消息（未 ACK）
        DF->>DF: ParseFn 校验/归一化（失败走侧输出）
        alt 解析失败
            DF->>G: 写 deadletter/events/*.jsonl
        else 解析成功
            DF->>G: 60s 窗口写 bronze Parquet(Zstd)
            DF->>CH: 4s 窗口 + shard_key 分组 + 2s 攒批 insert(events)
            CH->>CH: MV 同 shard 写入 orders / order_paid
            DF-->>PS: ACK（窗口结束/写成功）
        end
    end
    BI->>CH: SELECT ... FROM events / orders FINAL
```

**延迟预算（P95 目标 ≤ 15s）**：

| 环节 | 典型延迟 | 说明 |
| --- | --- | --- |
| Producer → Pub/Sub 确认 | < 100 ms | 批量发送（100 条 / 1MB / 50ms 延迟） |
| Pub/Sub → Dataflow 拉取 | 亚秒级 | 取决于 worker 数、订阅积压 |
| Dataflow 4s 固定窗口 | ≤ 4s | 窗口触发时进入攒批 |
| GroupIntoBatches（2s 或 5000 行） | ≤ 2s | 减少 insert 次数、控制 parts |
| ClickHouse `insert_distributed_sync=1` | 亚秒级 | 等所有 shard 落盘再确认，保证立即可查 |
| **端到端** | **约 2–8s，长尾 ≤ 120s** | 积压、重试、worker 扩缩容、MV 合并均计入长尾 |

### 3.2 离线链路（权威、可回刷）

```mermaid
sequenceDiagram
    autonumber
    participant SCH as Scheduler (UTC cron)
    participant WF as Cloud Workflows
    participant DP as Dataproc Serverless
    participant GCS as GCS bronze
    participant CAT as BigLake REST Catalog
    participant SILVER as Iceberg silver.events
    participant GOLD as Iceberg gold.daily_order_metrics

    SCH->>WF: HTTP POST executions（OAuth: scheduler SA）
    WF->>DP: batches.create(pysparkBatch, runtime 2.3, Iceberg jars)
    DP->>CAT: REST catalog 认证（lakehouse-batch SA）
    DP->>GCS: listStatus 按 mtime 过滤最近 lookback-hours 的 Parquet
    DP->>DP: 按 event_id row_number(ts desc) 批内去重
    DP->>SILVER: MERGE INTO ON event_id<br/>MATCHED AND source.ts >= target.ts UPDATE<br/>NOT MATCHED INSERT
    loop 每 30s 轮询 operation
        WF->>DP: operations.get
    end
    WF-->>SCH: 成功/失败（失败带 error）

    Note over DP,GOLD: 每日 Gold（手动或扩展调度）
    DP->>SILVER: 读取某 UTC 日事件，按 event_id 去重
    DP->>DP: 显式 StructType 解析 payload + 条件聚合 + 空输入门禁
    DP->>GOLD: MERGE ON (metric_date, country, channel)
    DP->>GOLD: 读回该日期校验并输出 merged/rows/orders_paid/amount
```

**为什么实时与离线分离**：实时链路要求低延迟、简单、可丢可重建；离线链路要求低成本、可修正、强幂等、可回刷。两者共享同一份事件契约和同一份 bronze 原始数据，但使用不同引擎（ClickHouse vs Spark/Iceberg），避免单一引擎同时承担两种冲突的负载特征。

### 3.3 跨层一致性策略

- **事实源**：bronze（原始事件）+ Iceberg silver（去重后事件）为权威；ClickHouse 与 gold 都是派生。
- **短期（秒级）**：看板读 ClickHouse；可能与离线结果有秒级/分钟级暂态差异，属预期。
- **长期（日级）**：Gold 由 silver 计算；可按 `(metric_date, country, channel)` 与 ClickHouse 结果做对账（差异超阈值告警/排查）；口径差异来源包括 ClickHouse 90d TTL、事件跨 UTC 日边界、迟到数据、未 FINAL 合并等。
- **回刷路径**：修正上游 → 重跑 `batch-run`（lookback 窗口容忍迟到/订正）→ 重跑 `gold-run GOLD_DATE=...`；ClickHouse 侧如需修复，从 brown 文件回放或重建。

## 4. 部署与运行时拓扑

```mermaid
flowchart TB
    subgraph VPC["VPC lakehouse-env-vpc（10.10.0.0/20）"]
        subgraph Subnet["Subnet（private_ip_google_access=true）"]
            subgraph GKE["GKE 集群（zonal, VPC-native, Dataplane V2, 私有节点）"]
                CP["控制面 172.16.0.0/28<br/>authorized networks"]
                subgraph GeneralPool["general 节点池<br/>e2-standard-2 · Spot · 1-3 节点"]
                    PM["PodMonitoring / 系统 Pods<br/>（生产可扩）"]
                end
                subgraph CHPool["clickhouse 节点池<br/>n2-standard-4 · 非 Spot · taint workload=clickhouse"]
                    K["Keeper StatefulSet<br/>prod: 3 Pods / 20Gi"]
                    S["ClickHouse StatefulSet<br/>prod: 2 shard × 2 replica<br/>4 Pods / 500Gi each"]
                end
                ILB["Internal LoadBalancer Service<br/>:8123 HTTP / :9000 native<br/>10.0.0.0/8 允许"]
                PODS["Pod CIDR 10.20.0.0/16"]
                SVCS["Service CIDR 10.21.0.0/20"]
            end
            NAT["Cloud Router + Cloud NAT<br/>仅出公网拉镜像等"]
        end
    end

    subgraph Managed["托管与 Serverless（项目内，VPC 之外）"]
        PUBSUB["Pub/Sub"]
        DFW["Dataflow workers（同项目网络访问 ILB）"]
        DPS["Dataproc Serverless"]
        GCSB["GCS Bucket"]
        WF["Workflows / Scheduler"]
        SM["Secret Manager"]
        MON["Cloud Monitoring / GMP"]
        AR["Artifact Registry"]
    end

    CP --- GKE
    GeneralPool --- PM
    CHPool --- K && S
    S --> ILB
    DFW -->|"内网访问 8123"| ILB
    DPS -->|"GCS FileIO / REST Catalog"| GCSB
    DFW -->|"写 bronze / deadletter"| GCSB
    DFW -->|"读 Secret"| SM
    DFW --> PUBSUB
    GKE -.->|"Private Google Access + NAT"| Managed
    S -.->|"9363 指标"| MON
    GKE -.->|"拉镜像"| AR
```

**关键部署参数（与代码一致）**：

| 维度 | 开发默认 | 生产 overlay / 建议 | 设计理由 |
| --- | --- | --- | --- |
| GKE 形态 | zonal（`asia-east1-a`） | 可改 regional 或多节点池 | zonal 省一个控制面费用与节点副本，成本优先；生产 HA 由 ClickHouse 副本承担 |
| 通用节点池 | 1–3 × `e2-standard-2`，Spot | 按需调大上限 | 可中断工作负载（PodMonitoring 等）用 Spot 降本 |
| ClickHouse 节点池 | 1–3 × `n2-standard-4`，非 Spot，带 taint | 按 `shards*replicas + keeper` 与资源 request 规划 min/max | 专用节点避免与批/流组件抢占；taint 保证只调度 ClickHouse |
| ClickHouse 拓扑 | 1 shard × 1 replica，Keeper 1 | 2 shard × 2 replica，Keeper 3 | 生产副本容忍单 Pod/节点故障，Keeper 3 容忍单节点失联 |
| ClickHouse 存储 | 100Gi / Pod | 500Gi / Pod，premium-rwo | 结合 90 天 TTL 与副本/分片公式规划（见 04 文档容量模型） |
| 服务暴露 | Internal LB 8123/9000 | 同左，可加 `loadBalancerSourceRanges` | Dataflow worker 在同 VPC 需要访问；绝不经公网暴露 ClickHouse |
| GCS | STANDARD + 生命周期 | 同左 | bronze 30 天 Nearline、90 天 Coldline，temp 7 天清理，归档版本保留 3 |
| 密钥 | Secret Manager 双密码 | 定期轮换 | 写入/只读账号分离；版本由 bootstrap 注入，不进 Terraform state |
| 环境 | `ENVIRONMENT=dev`，资源名前缀 `lakehouse-dev-` | 多环境独立项目或独立前缀/State | 命名隔离 + 独立 state 隔离 blast radius |

## 5. 技术栈映射

| 层次 | 技术 | 版本/配置（仓库为准） | 主要文件 |
| --- | --- | --- | --- |
| 表格式 | Apache Iceberg | Spark runtime 4.0_2.13:1.10.1 + gcp-bundle 1.10.1 | `infra/orchestration.tf`、`pipelines/batch/` |
| 元数据 | BigLake Iceberg REST Catalog | REST URI `biglake.googleapis.com/iceberg/v1/restcatalog`，vended-credentials | `scripts/bootstrap.sh`、Spark 配置 |
| 对象存储 | Google Cloud Storage | Parquet + Zstd，版本化 + 生命周期 | `infra/storage.tf` |
| 消息队列 | Cloud Pub/Sub | Topic + Pull 订阅 + DLQ，保留 7 天 | `infra/pubsub.tf` |
| 流处理 | Apache Beam / Dataflow | `apache-beam[gcp]==2.78.0`，`clickhouse-connect==1.14.0` | `pipelines/streaming/` |
| 批处理 | Dataproc Serverless | runtime 2.3（Spark 4.0 / Scala 2.13） | `pipelines/batch/`、`examples/.../orders_gold.py` |
| 实时服务 | ClickHouse | 官方镜像 26.3（digest 固定），ReplicatedReplacingMergeTree + Distributed | `charts/clickhouse/`、`sql/clickhouse/` |
| 协调服务 | ClickHouse Keeper | 26.3，生产 3 副本 | `charts/clickhouse/templates/keeper.yaml` |
| 编排 | Cloud Workflows + Scheduler | 单一 `submit_batch.yaml` 复用，UTC cron | `infra/workflows/`、`infra/orchestration.tf` |
| 容器平台 | GKE | 私有节点、VPC-native、Dataplane V2、Workload Identity、Managed Prometheus | `infra/gke.tf` |
| 编排 IaC | Terraform | provider google ~> 6.0，lock 文件已提交 | `infra/`、`.github/workflows/ci.yml` |
| 镜像仓库 | Artifact Registry | `lakehouse` Docker 仓库；配套 Artifact Analysis 扫描 | `infra/storage.tf`、`docs/security.md` |
| 身份 | IAM + Workload Identity | 6 个服务账号，KSA `lakehouse/clickhouse` 绑定 | `infra/iam.tf` |
| 密钥 | Secret Manager | 写入密码 + 只读密码两个 Secret | `infra/storage.tf`、`scripts/bootstrap.sh` |
| 可观测 | Cloud Monitoring + GMP | DLQ/积压告警策略；PodMonitoring 抓取 9363 | `infra/monitoring.tf`、Chart |

## 6. 运行时交互与失败边界（概览）

| 失败场景 | 系统行为 | 数据影响 | 恢复方式 |
| --- | --- | --- | --- |
| Pub/Sub 短暂不可用或生产者重试 | Producer 流控阻塞 + 回调重试/计数；消息至少一次 | 无丢失，可能重复 | 幂等收敛；DLQ 告警 |
| 某条消息格式非法 | ParseFn 侧输出到 `deadletter/events/`，主链路继续 | 坏消息隔离；不阻塞 | 排查日志/修上游/从 DLQ 回放 |
| Dataflow worker 重启/扩缩 | Beam 重试 bundle；窗口重新触发 | at-least-once 重复写入 | ClickHouse 按 `event_id` 版本列收敛；bronze 文件去重由 silver `MERGE` 完成 |
| ClickHouse 单 Pod/节点故障 | 同 shard 另一副本继续服务（prod）；Keeper 保多数派 | 无数据丢失（副本同步） | K8s 重建 Pod；`system.replicas` 检查 queue/delay |
| ClickHouse 整体故障 | 看板不可用；事件仍在 Pub/Sub（7 天）与 bronze | 实时层可重建 | 修复后 backlog 消化或从 bronze 回灌 |
| 批处理失败 | Workflow 返回失败；Scheduler 重试一次 | silver/gold 不更新（不影响实时） | 重跑 `batch-run` / `gold-run`（幂等） |
| 上游迟到/订正 | lookback 24h 重扫描，MERGE 按 `ts` 取新 | 最终收敛 | 手动回刷 `GOLD_DATE` |
| 小文件/快照增长 | 每周 maintenance 合并到 ~128MB、过期 7 天前快照 | 无业务影响 | 观察 `system.parts`、Iceberg 快照数 |

更完整的 FMEA、容量模型与演练见 [04-reliability-scalability-cost.md](04-reliability-scalability-cost.md)；数据契约与建模细节见 [03-data-architecture.md](03-data-architecture.md)；安全控制见 [05-security-architecture.md](05-security-architecture.md)。
