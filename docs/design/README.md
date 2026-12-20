# Lakehouse 系统设计文档

本目录从**系统设计与架构决策**视角，解释这套 GCP Lakehouse 为什么这样设计、每个技术为何被选择、有哪些替代方案与代价、在什么条件下应该重新评估。它和以下文档互补：

- [README.md](../../README.md)：部署与快速开始（How to deploy）
- [docs/operations.md](../operations.md)：日常运维与故障处置（How to operate）
- [docs/security.md](../security.md)：安全与供应链治理流程（How to secure）
- [docs/training/README.md](../training/README.md)：从 0 到专家的技术培训（How to learn）
- 本目录：设计意图、约束、权衡与决策记录（Why it is built this way）

## 文档地图

| 文档 | 内容 | 适合谁 |
| --- | --- | --- |
| [01-system-overview.md](01-system-overview.md) | 业务目标、质量属性/SLO、C4 架构视图、数据流全景、技术栈映射、设计原则 | 所有人，架构评审入口 |
| [02-technology-selection.md](02-technology-selection.md) | 逐技术选型分析：候选方案对比、选择理由、成本/风险、重评触发条件 | 架构师、Tech Lead、评审者 |
| [03-data-architecture.md](03-data-architecture.md) | 数据分层、事件契约、批流一致性、幂等与乱序、分区/文件布局、建模边界 | 数据工程师、DBA |
| [04-reliability-scalability-cost.md](04-reliability-scalability-cost.md) | SLO/错误预算、FMEA、备份与 DR、容量模型、扩展路径、成本模型与降本 | SRE、平台工程、负责人 |
| [05-security-architecture.md](05-security-architecture.md) | 信任边界与威胁模型、身份/网络/数据/供应链/审计的架构级设计 | 安全、平台工程 |
| [adr/README.md](adr/README.md) | 架构决策记录（ADR）索引与模板：每个关键决策一页纸记录 | 所有人，变更评审 |

## 一句话架构

**一个 Bucket 承载青铜/白银/黄金三层数据，Iceberg + BigLake REST Catalog 做开放湖存储；Pub/Sub → Dataflow 实时写入 GCS bronze 与 ClickHouse 服务层；Dataproc Serverless + Iceberg MERGE 负责 bronze → silver → gold 的幂等批处理；Cloud Workflows + Scheduler 编排；GKE 上以自研 Helm Chart 部署高可用 ClickHouse；全部基础设施由 Terraform 声明、按组件拆分最小权限服务账号、以托管服务优先来压缩 CVE 与运维面。**

```mermaid
flowchart LR
    subgraph Producers["事件生产方"]
        P1["业务应用 / CDC<br/>生产者"]
        P2["订单实例 Producer<br/>examples/orders-realtime"]
    end

    subgraph Realtime["实时链路（秒级）"]
        PS["Cloud Pub/Sub<br/>events-raw + DLQ"]
        DF["Dataflow / Apache Beam<br/>解析 · 窗口 · 攒批"]
        CH["ClickHouse on GKE<br/>实时服务层"]
    end

    subgraph Lake["开放湖存储（GCS 单 Bucket）"]
        BR["bronze/events<br/>Parquet + Zstd"]
        DL["deadletter/events<br/>JSONL"]
        IC["Iceberg silver / gold<br/>BigLake REST Catalog"]
    end

    subgraph Batch["离线链路（幂等批处理）"]
        WF["Cloud Workflows<br/>submit_batch.yaml"]
        SC["Cloud Scheduler<br/>每日 02:15 / 每周日 03:00 UTC"]
        DP["Dataproc Serverless<br/>PySpark + Iceberg"]
    end

    subgraph Consume["消费方"]
        BI["看板 / BI / 临时查询<br/>reader 只读账号"]
        GOLD["Gold 经营指标<br/>财务 / 运营"]
        MAINT["Iceberg 维护<br/>合并小文件 / 过期快照"]
    end

    P1 --> PS
    P2 --> PS
    PS --> DF
    DF --> BR
    DF --> DL
    DF --> CH
    BR --> DP
    IC <--> DP
    SC --> WF
    WF --> DP
    DP --> GOLD
    DP --> MAINT
    CH --> BI
    IC --> BI
```

## 设计原则（贯穿所有决策）

| 原则 | 含义 | 在本仓库中的体现 |
| --- | --- | --- |
| 托管优先，压缩 CVE 面 | 能用 GCP 托管服务承担补丁与 SLA 的，不自建；必须自建的部分用官方镜像 + 最小加固 | Pub/Sub、Dataflow、Dataproc Serverless、Workflows、GCS、BigLake 均为托管；唯一自建组件 ClickHouse 使用官方镜像、固定 digest、非 root、NetworkPolicy、PodMonitoring |
| 单一事实源，派生可重建 | 湖存储是真相；实时服务层与 Gold 都是可重放派生 | bronze 保留原始事件（GCS 版本化）；silver/gold 在 Iceberg；ClickHouse 90 天 TTL 可随时从 bronze 回灌 |
| 至少一次 + 幂等收敛 | 不追求昂贵的端到端 exactly-once，而是让每一层在 at-least-once 下结果正确 | Pub/Sub 重投 → Dataflow 重试 → ClickHouse `ReplacingMergeTree`（版本列）→ Iceberg `MERGE WHEN MATCHED AND source.ts >= target.ts` → Gold `MERGE` |
| 批流分层，职责清晰 | 实时链路负责“秒级可查 + 原始留存”，离线链路负责“低成本、可修正、可回刷的权威结果” | 实时不写 Iceberg，离线不写 ClickHouse；两边通过同一份 bronze 事件与统一契约对齐 |
| 成本按数据温度分层 | 热数据贵但快、冷数据便宜但慢，生命周期自动迁移 | GCS：bronze 30 天转 Nearline、90 天转 Coldline；ClickHouse TTL 90 天；Iceberg 每周合并到 128MB 文件并过期 7 天前快照 |
| 最小权限与身份隔离 | 每个运行组件一个服务账号，只给必需角色与资源级权限；人机分离，读写分离 | 6 个 Terraform 服务账号 + Workload Identity；ClickHouse `lakehouse` 写账号与 `reader` 只读账号分离；Dataflow 只能读写入密码 Secret |
| 声明式基础设施与可回滚 | 环境可重建、变更可审阅、漂移可检测 | 全部资源 Terraform 化；镜像 digest 固定；Kubernetes 资源用 Helm 模板化；CI 做 `terraform validate`、`helm lint/template`、单测、CVE 门禁 |
| 显式记录取舍 | 每个关键选择都写下背景、替代方案、代价与重评触发条件 | [02-technology-selection.md](02-technology-selection.md) 与 [adr/](adr/README.md) |

## 关键约束（设计输入）

- **部署位置**：Google Cloud（GKE、GCS、Pub/Sub、Dataflow、Dataproc Serverless、BigLake、Secret Manager、Cloud Monitoring）。
- **成本约束**：不能按“搭一套大厂平台”预算；需要开发环境单节点可跑、生产通过 overlay 和生命周期控制成本。
- **安全约束**：不引入已知高危 CVE 的开源依赖；优先托管服务；镜像可追溯（digest）、依赖可扫描（pip-audit）、镜像仓库有扫描与准入手段（Artifact Analysis、可选 Binary Authorization）。
- **实时性**：核心事件从产生到可在 ClickHouse 查询目标 P95 ≤ 15 秒、长尾 ≤ 120 秒。
- **规模**：设计目标 TB～PB 级湖存储、日增千万级事件；当前脚手架与容量公式支持横向扩展，不追求一上来就跨区域多活。
- **团队规模假设**：小到中型数据平台团队；优先减少需要 7×24 值守的组件（因此不引入 Kafka/Operator/Airflow 集群）。

## 核心架构决策索引（ADR 摘要）

| ADR | 决策 | 一句话理由 | 文档 |
| --- | --- | --- | --- |
| 001 | 采用 Apache Iceberg 作为开放表格式 | 开放、引擎无关、支持行级更新/快照/分区演进，同时兼容 Spark 与 BigQuery 生态 | [001](adr/001-iceberg-table-format.md) |
| 002 | 使用 BigLake 托管 Iceberg REST Catalog | 零自运维、与 GCP 权限/凭证集成，避免再运维一套 HMS/Nessie | [002](adr/002-managed-biglake-rest-catalog.md) |
| 003 | GCS + Parquet/Zstd + 生命周期分层 | 对象存储无限扩展、按量计费、压缩与冷热分层显著降本 | [003](adr/003-gcs-object-storage-lifecycle.md) |
| 004 | Pub/Sub + Dataflow 双写 bronze 与 ClickHouse | 托管流处理自动扩缩、窗口/攒批原生支持，秒级与低运维兼得 | [004](adr/004-pubsub-dataflow-hybrid-ingest.md) |
| 005 | Dataproc Serverless 承担批处理与维护 | 按批计费、无集群运维、原生支持 Spark + Iceberg | [005](adr/005-dataproc-serverless-batch.md) |
| 006 | ClickHouse 自研 Helm 部署在 GKE | 成本可控、完全掌控副本/分片/配置，同时避免引入 Operator 依赖 | [006](adr/006-clickhouse-gke-helm.md) |
| 007 | ClickHouse 采用 ReplacingMergeTree + Distributed + 本地表 MV | at-least-once 下幂等、读路径简单，避免跨分片 MV 写入放大 | [007](adr/007-clickhouse-modeling.md) |
| 008 | Cloud Workflows + Scheduler 编排批处理 | 无需维护 Airflow/Composer，一个 YAML 工作流复用多种 Spark 作业 | [008](adr/008-workflows-scheduler-orchestration.md) |
| 009 | Terraform + 自研轻量 Helm Chart | 基础设施声明式、可复现；Chart 无第三方依赖，升级路径透明 | [009](adr/009-terraform-and-custom-helm.md) |
| 010 | Workload Identity + 分组件最小权限服务账号 | 消除静态密钥，按组件隔离 blast radius，契合 least privilege | [010](adr/010-workload-identity-least-privilege.md) |
| 011 | 供应链安全内建（官方镜像/digest/Analysis/Binary Auth/pip-audit） | 用平台门禁而非流程口号控制 CVE 与镜像来源 | [011](adr/011-supply-chain-security.md) |
| 012 | 事件信封契约 + payload 字符串灵活承载 | 统一公共字段便于路由和治理，业务负载演进不影响平台层 | [012](adr/012-event-envelope-contract.md) |
| 013 | Cloud Monitoring + GMP/PodMonitoring 可观测 | 托管监控减少自建 Prometheus/Grafana/Alertmanager 的运维与高可用成本 | [013](adr/013-managed-observability.md) |

完整“候选方案对比 + 代价 + 重评触发条件”见 [02-technology-selection.md](02-technology-selection.md)；每条 ADR 的上下文与结果见 [adr/](adr/README.md)。

## 如何评审一个架构变更

1. 先看是否改变 [01-system-overview.md](01-system-overview.md) 中的约束或质量属性；若改变，先更新文档与 SLO。
2. 对照 [02-technology-selection.md](02-technology-selection.md) 的重评触发条件判断是否到了换方案的阈值。
3. 若引入新组件/新依赖：必须回答 CVE 与补丁责任、成本、运维值班、失败模式、数据一致性、退出成本六个问题。
4. 新增或推翻关键决策时写一条 ADR（模板见 [adr/README.md](adr/README.md)），状态标为 `Proposed`，评审通过后改 `Accepted`。
5. 同步更新 `docs/operations.md`、`docs/security.md` 与培训课程中的相关章节，保持文档与代码一致。
