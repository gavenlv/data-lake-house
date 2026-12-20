# 02 技术选型与解析（Technology Selection & Rationale）

本文档回答三个问题：**用了什么、为什么选它而不是别的、什么情况下应该换掉它**。每个选型都按统一结构展开：背景与约束 → 候选方案对比 → 选择理由 → 代价与风险 → 重评触发条件，并对应到 [adr/](adr/README.md) 中的决策记录。

## 1. 选型方法与评价维度

由于约束是“**低成本 + 不引入 CVE 高风险 + GCP 部署 + 大规模 + 秒级实时**”，每项技术按以下维度打分（H/M/L 为相对判断，不是绝对值）：

| 维度 | 说明 | 权重 |
| --- | --- | --- |
| 托管程度 / 运维面 | 是否需要 7×24 值守、打补丁、集群扩缩与高可用自建 | 高 |
| CVE 与供应链风险 | 依赖数量、镜像来源、补丁频率、是否有官方安全公告与 LTS | 高 |
| 实时访问能力 | 秒级可查、并发查询、聚合性能 | 高 |
| 大规模与成本 | TB～PB 存储成本、计算按量/弹性、冷热分层能力 | 高 |
| GCP 原生集成 | IAM、Workload Identity、Private Google Access、计费与运维体验 | 中高 |
| 数据开放性与退出成本 | 是否开放格式、是否易被其他引擎读取、锁定程度 | 中高 |
| 工程复杂度与团队认知 | 学习/招聘/调试成本、组件数量、故障面 | 中 |

**核心取向**：把“必须自建”的面积压到最小（只有 ClickHouse 集群本身与轻量 Helm Chart），其余尽量使用托管服务；数据物理格式保持开放（Parquet + Iceberg），使计算引擎和查询引擎可替换。

## 2. 总体选择一览

```mermaid
flowchart TB
    subgraph Decision1["数据湖底座（Storage & Table）"]
        D1A["Iceberg 表格式"]
        D1B["GCS 对象存储"]
        D1C["BigLake REST Catalog 托管元数据"]
    end
    subgraph Decision2["数据接入与处理（Ingest & Compute）"]
        D2A["Pub/Sub 托管消息缓冲"]
        D2B["Dataflow / Beam 流处理"]
        D2C["Dataproc Serverless 批处理"]
    end
    subgraph Decision3["服务与编排（Serve & Orchestrate）"]
        D3A["ClickHouse on GKE 实时服务层"]
        D3B["Cloud Workflows + Scheduler 编排"]
    end
    subgraph Decision4["平台与治理（Platform & Governance）"]
        D4A["GKE + 自研 Helm Chart"]
        D4B["Terraform IaC"]
        D4C["Workload Identity + 多 SA + Secret Manager"]
        D4D["Cloud Monitoring + GMP"]
        D4E["Artifact Registry + Analysis + Binary Auth（可选）"]
    end

    Decision1 --> Decision2 --> Decision3
    Decision4 -.-> Decision1
    Decision4 -.-> Decision2
    Decision4 -.-> Decision3
```

| 层 | 选择 | 最主要理由 | 主要代价/风险 | 重评触发条件 |
| --- | --- | --- | --- | --- |
| 表格式 | Apache Iceberg | 开放、快照/行级 MERGE/分区演进，Spark 与 BigQuery 生态均支持 | 小文件与快照需定期维护 | 主流引擎全面转向其他开放标准且社区迁移明确 |
| 元数据 | BigLake REST Catalog | 托管、零运维、与 GCP IAM/凭证集成 | 依赖 GCP，部分存储过程能力需实测 | 需要跨云统一 catalog 或 BigLake 能力不满足 |
| 存储 | GCS + Parquet/Zstd + 生命周期 | 无限扩展、按量计费、冷热分层降本、版本化 | 请求费用、跨区/跨云出口费 | 跨云/本地强需求；请求费用成为主要成本 |
| 消息 | Cloud Pub/Sub | 全托管、无限吞吐、7 天保留、DLQ/重试原生 | 不保证全局顺序；无长期日志重放消费 | 需要 Kafka 协议兼容、超长留存、生态连接器 |
| 流处理 | Dataflow（Apache Beam） | 窗口/攒批/自动扩缩、托管 worker、无需调集群 | 按资源计费；Beam 生态与本地调试门槛 | 团队重度 Flink 生态/需要复杂 CEP 状态机 |
| 批处理 | Dataproc Serverless | 按批计费、无集群运维、兼容 Spark + Iceberg | 冷启动、runtime 版本与 jar 匹配需维护 | 作业长期运行/需要常驻 Spark 集群或更低单次成本 |
| 实时服务 | ClickHouse | 列式 + 高压缩 + 极快聚合，成本远低于高并发 OLAP 托管按扫描计费 | 自建集群运维、副本/分片/合并需治理 | 需要千级并发点查/事务/跨区域托管 SLA，或团队无 DBA |
| 部署 ClickHouse | GKE + 自研 Helm | 成本可控、无第三方 Operator 依赖、模板透明 | 无自动故障转移/扩缩 Operator 能力，需人工/脚本 | 集群规模超过几十节点、需要自动 rebalance/升级 |
| 编排 | Cloud Workflows + Scheduler | 零运维、一个工作流复用、重试与审计简单 | DAG 表达能力有限、无复杂依赖调度 | 数百个作业依赖、回填编排、复杂 SLA 管理 |
| IaC | Terraform | 成熟、provider 覆盖全、plan 可审阅 | state 管理与锁、需 GitOps 纪律 | 需要 Kubernetes 原生 GitOps（Argo/Config Connector）统一管控 |
| 身份 | Workload Identity + 多 SA | 无静态密钥、组件级最小权限 | IAM 绑定较多，权限审计成本 | 多租户/多项目强隔离需求 |
| 可观测 | Cloud Monitoring + GMP | 托管、与 GCP 资源天然集成、无需运维 Prometheus/Alertmanager | 自定义查询/看板不如 Grafana 灵活 | 需要跨云统一观测、超大规模自定义指标成本敏感 |
| 镜像供应链 | 官方镜像 + digest + Artifact Analysis | 来源可控、可扫描、可准入（Binary Authorization 开关） | 扫描不等于零漏洞，需要人工评审 | 组织已有统一可信仓库/签名体系 |

---

## 3. 逐项选型解析

### 3.1 表格式：Apache Iceberg（ADR-001）

**背景**：需要开放湖存储支撑批处理写入与更新、历史回溯、Schema/分区演进，并与 Spark 等引擎解耦。

| 候选 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| **Apache Iceberg**（选定） | 开放规范、多引擎、隐藏分区/分区演进、快照与时间旅行、MERGE 成熟、BigLake 原生托管 REST catalog 支持 | 小文件/快照需维护；Spark runtime 与 iceberg jars 版本必须匹配 | 采用 |
| Delta Lake | Databricks 生态强、Spark 体验好 | 开放性与多引擎支持历史上弱于 Iceberg（虽然持续改进），GCP 生态支持不如 Iceberg + BigLake | 次级备选 |
| Apache Hudi | 写入优化完善（upsert 强） | 运维与表服务复杂，Spark 依赖紧密，引擎覆盖较窄 | 不选 |
| 仅 Parquet + Hive 分区表 | 最简单、无额外依赖 | 无原子提交/无行级更新/无快照与时间旅行，Schema 演进差，并发写易损坏元数据 | 仅作为 bronze 原始区方案 |

**选择理由**：
1. **开放与低锁定**：表格式是数据底座最大长期资产，Iceberg 规范由多厂商共同维护，数据与元数据不绑定单一计算引擎。
2. **满足批处理语义**：`MERGE INTO`（按 `event_id` 幂等更新）与 `rewrite_data_files` / `expire_snapshots` 直接支撑本平台的 at-least-once 幂等与维护需求，无需自己实现分区覆盖或全量重写。
3. **GCP 托管支持成熟**：BigLake Iceberg REST Catalog 可作为托管目录，省去 Hive Metastore/Nessie 的自建运维。

**代价与缓解**：
- 维护：每周 `rewrite_data_files`（binpack，目标 128MB）和 `expire_snapshots`（保留 7 天 / 至少 5 个快照）巡检；见 `docs/operations.md`。
- 版本匹配：`iceberg-spark-runtime-4.0_2.13:1.10.1` 与 Dataproc runtime 2.3 绑定，升级需回归 `batch-run`、`gold-run`。
- 依赖能力验证：存储过程依赖 REST catalog 支持情况，作业失败可看 Workflow 错误日志并按需拆分执行（代码注释已注明）。

**重评触发条件**：需要跨云统一表格式治理且引擎不支持 Iceberg；或写入模式变为高频单行点更新为主（需对比 Hudi/湖仓数据库）。

### 3.2 元数据目录：BigLake Iceberg REST Catalog（ADR-002）

| 候选 | 运维面 | GCP 集成 | 锁定/扩展 | 结论 |
| --- | --- | --- | --- | --- |
| **BigLake REST Catalog**（选定） | 托管，零运维 | IAM、vended-credentials、项目计费原生 | 依赖 GCP，但走标准 Iceberg REST 协议 | 采用 |
| 自建 Hive Metastore | 需要数据库 + HMS 高可用 + 升级 | 需自管认证/网络暴露 | 生态最广但组件老、运维重 | 不选 |
| Project Nessie / Polaris | Git-like 分支/多租户能力强 | 需自建服务与存储 | 适合多团队分支治理 | 暂无需要，作为演进 |
| AWS Glue | — | GCP 上不适用 | 跨云方案 | 不选 |

**选择理由**：自建 Hive Metastore 至少引入一个数据库和一套 Java 服务的高可用运维与补丁责任，与“托管优先、压缩 CVE 面”矛盾；BigLake REST Catalog 走标准 REST 协议，Spark 通过 `type=rest` 接入，未来迁移/共存成本可控。

**代价与缓解**：GCP 平台依赖；某些 Iceberg 存储过程/维护操作支持度需以作业日志与实测为准（`iceberg_maintenance.py` 文档已注明）。通过保留开放 Parquet 文件和标准 REST 协议降低退出成本。

**重评触发条件**：出现多团队 Git-like 数据版本/分支发布诉求；跨云统一 catalog 需求；BigLake 无法支持关键存储过程且无法绕过。

### 3.3 存储：GCS + Parquet/Zstd + 生命周期分层（ADR-003）

**背景**：TB～PB 数据必须以最低成本长期保存，并允许多引擎直接读取。

| 候选 | 成本 | 扩展性 | 与湖格式契合 | 结论 |
| --- | --- | --- | --- | --- |
| **GCS**（选定） | 按量计费 + 自动冷热分层 | 无限 | 与 Iceberg `GCSFileIO`、BigLake 原生 | 采用 |
| HDFS on GCE/GKE | 需常驻节点与副本，成本高 | 受节点规模限制 | 需迁移与运维 | 不选 |
| Persistent Disk / Filestore | 单卷容量/性能与副本成本高 | 有限 | 不适合 PB 级共享湖 | 不选 |
| 其他云对象存储 | 跨云出口费与延迟 | 高 | 不契合 GCP 架构 | 不选 |

**设计细节与理由**：
- **Parquet + Zstd**：列式压缩率高，Spark/Beam/ClickHouse 生态成熟；bronze 直接以 Parquet 落盘，避免额外序列化层。
- **单 Bucket 多前缀**（`bronze/`、`deadletter/`、`lakehouse/`、`pipelines/`、`temp/`）：便于生命周期规则按前缀区分；`uniform_bucket_level_access` + `public_access_prevention=enforced` 降低误公开风险。
- **版本化 + 非当前版本保留 3 个**：防误删/误覆盖，兼顾成本。
- **生命周期**：bronze 30 天 Nearline、90 天 Coldline；temp 7 天删除。冷热分层直接回应“低成本 PB 级”。
- **桶位置与计算同区域**（默认 `asia-east1`）：避免跨区请求延迟与出口费用。

**代价与风险**：GCS 请求次数费用在极高频小文件场景可能上升 → 通过 60s 窗口落盘、快照合并减少文件数；Nearline/Coldline 有最低存储时长与取回费用 → bronze 冷数据主要用于回放/审计而非高频随机读，前提成立；若未来需频繁回放冷数据，应调整生命周期策略或使用副本分层。

**重评触发条件**：bronze 冷数据取回成本超过重新落盘；跨云分析成为常态（需要 Linux Foundation 风格开放存储或迁移方案）。

### 3.4 消息缓冲：Cloud Pub/Sub（ADR-004 部分）

| 候选 | 运维 | 吞吐/规模 | GCP 集成 | 长期回放 | 结论 |
| --- | --- | --- | --- | --- | --- |
| **Cloud Pub/Sub**（选定） | 全托管 | 高、自动扩缩 | Dataflow 原生 IO、IAM、DLQ、监控原生 | 最多 7 天（`events-stream` 配置 7 天） | 采用 |
| 自建 Kafka | 需 broker/ZK 或 KRaft 运维、容量规划、升级打补丁 | 高但需自己扩 | 需自管安全与监控 | 长期日志可重放 | 不选（作为演进备选） |
| Confluent Cloud | 托管 Kafka、生态强 | 高 | 额外采购与网络配置 | 长期 | 成本敏感期不选 |
| Kinesis | — | — | 非 GCP 原生 | — | 不选 |

**选择理由**：
1. **缓冲语义足够**：平台需要的是削峰、at-least-once、重试和 DLQ；Pub/Sub 原生提供 ack deadline、重试策略、死信策略与 7 天保留。
2. **零运维与原生集成**：Dataflow `ReadFromPubSub`、Cloud Monitoring 指标（`num_undelivered_messages`）直接可用，无需再维护 Kafka 集群和监控。
3. **ordering key**：生产者可为同一业务键（如 `order_id`）设置 ordering key，且订阅启用了 `enable_message_ordering = true`；但平台正确性最终依赖事件时间戳/版本列而非投递顺序（Dataflow shuffle 与重试可能改变顺序）。

**代价与风险**：
- 保留期 7 天：超过 7 天的重放依赖 GCS bronze 而不是消息队列；已在架构中体现“bronze 是长期重放源”。
- 消费语义为 at-least-once：必须在 ClickHouse/Iceberg 幂等收敛（见 03 文档）。
- 超长日志留存/多消费组独立的消费进度/大量按 key 分区场景需要 Kafka 生态时，需重评。

**重评触发条件**：需要 >7 天消息级重放、Kafka 协议兼容生态（Connector/Schema Registry 深度绑定）、或多团队独立 consumer group 管理；或成本模型显示超大规模下 Pub/Sub 显著贵于自管 Kafka。

### 3.5 流处理：Dataflow / Apache Beam（ADR-004）

| 候选 | 运维 | 窗口/状态/恰批能力 | 弹性 | 结论 |
| --- | --- | --- | --- | --- |
| **Dataflow（Beam）**（选定） | 托管 worker，自动扩缩 | `WindowInto`、`GroupIntoBatches`、侧输出、重试原生 | 自动扩缩（默认 `STREAM_MAX_WORKERS=2` 可调） | 采用 |
| Spark Structured Streaming on Dataproc | 需管理集群/成本持续 | 微批模型，低延迟需调参 | 集群常驻成本高 | 不选（可用但成本/运维逊色） |
| Apache Flink（自建/托管） | 需运维或托管成本高，GCP 无原生托管 | 事件时间/状态/CEP 最强 | 需自管或采购 | 不选 |
| Cloud Run 拉取 Pub/Sub 自写消费者 | 托管 | 需自己实现窗口/攒批/重试与 checkpoint | 弹性好 | 简单场景可选，复杂窗口/攒批成本高 |
| 直接写入 ClickHouse + Pub/Sub 触发触发式函数 | 最简单 | 无缓冲与窗口，写入风暴/parts 压力大 | — | 反模式，不选 |

**选择理由**：
1. **延迟与攒批可控**：固定窗口 4s + `GroupIntoBatches(batch_size=5000, max_buffering_duration_secs=2)` 把事件聚成批，显著降低 ClickHouse insert 次数与 parts 压力，同时保持秒级延迟。
2. **双写与侧输出自然**：同一 DAG 同时写 bronze Parquet（60s 窗口）与 ClickHouse（4s 窗口），解析失败经 `TaggedOutput("dead_letter")` 隔离。
3. **托管弹性与可更新**：`make stream-update` 用 `--update` 原地更新兼容变更，避免再运维一套流计算集群。

**代价与风险**：Beam 编程模型与本地调试门槛；Dataflow 成本随 worker/持续时间增长（可通过 `STREAM_MAX_WORKERS`、窗口/批次参数调优）；无状态函数可重启，幂等性必须由下游保证。

**重评触发条件**：需要复杂事件处理/跨事件长状态机/毫秒级延迟 → 评估 Flink；或团队已有成熟 Spark 流平台且成本更优 → 评估 Structured Streaming。

### 3.6 批处理：Dataproc Serverless（ADR-005）

| 候选 | 运维 | Spark/Iceberg 兼容 | 成本模型 | 结论 |
| --- | --- | --- | --- | --- |
| **Dataproc Serverless**（选定） | 无集群，按 batch 生命周期 | 原生 Spark runtime 2.3 + 自定义 jars（Iceberg） | 按批资源计费，空闲不花钱 | 采用 |
| Dataproc 托管集群（常驻） | 需管理集群/自动伸缩/版本升级 | 完全可控 | 常驻空转成本高 | 不选（除非大量长时作业） |
| BigQuery SQL 直接转换 | 零运维 | SQL 强，但 Spark/Iceberg MERGE 与自定义作业受限 | 按扫描/计算计费 | 不选（数据湖与 Spark 生态需 Iceberg 写入） |
| Cloud Run Jobs + 容器化 Spark | 托管但自管 Spark runtime 镜像与调优 | 可 | 按用量 | 复杂度更高，不优先 |
| Spark on GKE（自建） | 需调度与资源治理 | 可 | 共享集群但运维重 | 不选 |

**选择理由**：
1. 每日批处理、每周维护、Gold 聚合都是**短时、事件驱动**作业，Serverless 的“用完即走”与这些负载完美匹配，避免为每天几十分钟计算养一个常驻集群。
2. **兼容既有 Spark + Iceberg 代码**：`bronze_to_iceberg.py`、`iceberg_maintenance.py`、`orders_gold.py` 都是标准 PySpark，未来迁移到其他 Spark 平台成本低。
3. 通过 `runtimeConfig.properties` 注入 Iceberg jars 与 REST catalog 配置，由 Cloud Workflows 统一提交，代码与配置解耦。

**代价与风险**：每次批处理有冷启动（分钟级），不适合秒级交互；runtime 版本与 Iceberg jars 需要人工匹配并回归；BigLake REST Catalog 存储过程支持度需实测。运维上以 Workflow 执行记录与 Dataproc batch 日志观测。

**重评触发条件**：出现持续数小时的高并发 Spark 负载（常驻集群/Dataproc on GKE 可能更便宜）；或需要更低冷启动延迟的交互式 SQL/ETL（评估 BigQuery/ClickHouse SQL）。

### 3.7 实时服务层：ClickHouse（ADR-006、ADR-007）

**背景**：需要秒级可查、支持高并发看板聚合与明细点查，同时在 GCP 上保持成本可控。

| 候选 | 查询性能/成本 | 实时写入 | 运维 | 结论 |
| --- | --- | --- | --- | --- |
| **ClickHouse（自建 on GKE）**（选定） | 列式 + 高压缩 + 聚合极快；自建资源成本可控 | 批量 insert 吞吐高；ReplacingMergeTree 幂等 | 需自管副本/分片/Keeper/升级；HashMap/Chart 自研降低复杂度 | 采用 |
| BigQuery | 托管零运维、Serverless、生态强 | Streaming API/CDC 可，但高并发小查询按扫描计费成本难控、延迟非秒级点查定位 | 极低 | 备选/补充（离线分析、跨源联邦） |
| Apache Druid | 实时 OLAP、预聚合强 | 好 | 组件多（Coordinator/Historical/Broker/Overlord/MiddleManager/ZK），运维重 | 不选 |
| StarRocks / Apache Doris | 现代 MPP、JOIN 强、运维相对简单 | 好 | 需自建或商业版；GCP 生态集成少 | 备选 |
| OpenSearch / Elasticsearch | 全文检索强 | 好 | 聚合/存储成本高、非列式分析最佳 | 不选 |
| PostgreSQL | 事务强 | 行存储，分析型聚合在大数据量下性能差 | 成熟 | 不选（仅适合元数据/小表） |

**选择理由**：
1. **查询性价比**：看板类 SQL 以时间范围扫描 + 聚合 + 去重为主，ClickHouse 列式存储、向量化执行、稀疏主键索引与高压缩率使得单机即可承载高并发秒级查询；相比按扫描计费的 Serverless OLAP，在“固定资源、持续查询”模式下成本可预测且通常更低。
2. **写入模型契合**：Dataflow 批量 insert 到 `Distributed` 表，配合 `ReplicatedReplacingMergeTree(ingested_at)` 在 at-least-once 重试下天然幂等；`LowCardinality` 优化枚举列，`TTL` 控制热数据窗口。
3. **可自建可控**：不依赖闭源/商业许可；GKE 上以 StatefulSet + Keeper 部署，资源规格、存储、网络、安全上下文完全透明。

**部署形态选择：自研 Helm vs Operator/Cloud/VM**：

| 方式 | 优势 | 代价 | 结论 |
| --- | --- | --- | --- |
| **自研 Helm Chart**（选定） | 无第三方 CRD/Operator 依赖，CVE 面小、升级透明；精确控制 Pod ordinal→shard/replica、Keeper、PDB、PodMonitoring、NetworkPolicy | 缺自动故障转移/自动 rebalance/自动扩缩；升级与扩容需 Runbook | 采用（当前规模） |
| ClickHouse Operator（Altinity 等） | 自动管理集群、扩缩/升级/配置 | 引入 Operator 及其依赖与权限，需跟进其 CVE 与版本 | 备选（规模增大时重评） |
| ClickHouse Cloud | 全托管、自动扩缩、备份 | 数据出 VPC/成本模型不同；VPC 互联与数据驻留需评估 | 备选（团队无 DBA 时） |
| VM 上手动部署 | 直接 | 无声明式管理、漂移风险高 | 不选 |

**代价与风险**：需自行承担副本同步监控、parts 数量治理、磁盘扩容、版本升级回归；单节点 zonal GKE 存在节点级单点（生产通过 2×2 副本 + 3 Keeper + PDB 缓解，但节点池最小节点数需满足反亲和前提下多节点调度）。多 shard 下 `Distributed(..., rand())` 带来状态表跨 shard 去重边界与聚合成本（见 03 文档 §6.3）。9 个 Pod 的手工运维在规模变大后边际成本上升。

**重评触发条件**：ClickHouse 节点/数据规模超过几十节点或需要自动化扩缩/rebalance/备份编排 → 引入 Operator 或评估 ClickHouse Cloud；需要高频复杂多表 JOIN/更新事务 → 评估 StarRocks/Doris 或 BigQuery；查询以超大规模低频扫描为主且希望零运维 → BigQuery。

### 3.8 编排：Cloud Workflows + Cloud Scheduler（ADR-008）

| 候选 | 运维 | 表达力/DAG | 成本 | 结论 |
| --- | --- | --- | --- | --- |
| **Workflows + Scheduler**（选定） | 完全托管 | YAML 顺序/分支/轮询/重试，满足“提交 batch + 等待”模式 | 调用次数计费，量小 | 采用 |
| Cloud Composer（Airflow） | 托管但环境常驻费用高、升级需关注 | 最强，插件丰富 | 每月固定环境费用显著 | 不选（小团队成本不划算） |
| Dataproc Workflow Templates | 托管、与 Dataproc 集成 | 只编排 Dataproc 作业，能力有限 | 低 | 备选（但跨任务扩展弱） |
| 自建 Airflow on GKE | 需运维 scheduler/webserver/worker/DB | 强 | 人力+资源成本高 | 不选 |
| Cloud Run jobs + 自定义调度 | 弹性 | 需自己实现编排/轮询/状态 | 中 | 不选 |

**选择理由**：本平台的编排需求本质是“**定时或手动触发 → 提交一个参数化的 Dataproc batch → 轮询直到完成 → 返回状态**”。一个不到 60 行的 `submit_batch.yaml` 就覆盖了 bronze→silver、Iceberg 维护、Gold 三种作业（通过入参区分脚本与参数），不需要 Airflow 的 DAG 调度、连接器生态和常驻环境费用。Cloud Scheduler 负责 UTC cron、OAuth 调用与简单重试。

**代价与风险**：复杂依赖 DAG、任务重试策略、回填（backfill）与可视化运维能力弱；轮询间隔 30s 会带来少量完成检测延迟；多个 Spark 作业编排依赖时需在 YAML 中显式串联。所有执行都有 `gcloud workflows executions` 可审计。

**重评触发条件**：作业数量达到数十~数百个且依赖复杂、需要统一回填与 SLA 视图；团队已有 Composer 预算与运维能力；需要跨系统复杂分支编排。

### 3.9 容器平台与部署：GKE + 自研 Helm + Terraform（ADR-006、ADR-009）

- **为什么 GKE 而不是 Cloud Run**：ClickHouse 需要**有状态、持久化卷、稳定网络标识（StatefulSet headless）、副本间与 Keeper 协调、长生命周期进程与自定义端口（8123/9000/9363）**；Cloud Run 适合无状态请求型服务，不适合常驻有状态集群。
- **为什么不是 VM 手工部署**：GKE 提供声明式滚动升级、自愈、PDB、拓扑分布、NetworkPolicy、Workload Identity、PodMonitoring 等能力，且 Terraform 可完整描述；VM 手工部署会产生漂移与重复运维。
- **为什么自研 Helm Chart**：只需 StatefulSet/Service/ConfigMap/Secret 挂载/NetworkPolicy/PDB/PodMonitoring 这些 K8s 原生对象；自研 Chart 无第三方依赖、模板可审计，能精确表达“按 Pod ordinal 计算 `CH_SHARD/CH_REPLICA`”和配置合并。代价是无 Operator 自动化（见 3.7）。
- **为什么 Terraform**：GCP provider 覆盖本仓库全部资源（网络、GKE、GCS、Pub/Sub、IAM、Secret Manager、Workflow、Scheduler、Monitoring），`terraform plan` 可评审，`validate/fmt` 可进 CI；状态文件锁文件（`.terraform.lock.hcl`）提交到 Git 保证 provider 版本可复现。替代方案 Config Connector（K8s CRD 管理 GCP 资源）需要集群先存在，存在引导问题；Pulumi 引入另一种语言与状态管理；Deployment Manager 已显式弃用。
- **环境划分**：通过 `environment` 与资源名前缀 `lakehouse-<env>` 区分；生产建议**独立 GCP 项目 + 独立 Terraform state bucket/前缀**，避免 dev/prod 共享 IAM 与配额 blast radius。

**重评触发条件**：需要多集群/多环境 GitOps（Argo CD/Flux）统一发布；集群内 GCP 资源需要 CRD 原生管理；有专职 SRE 团队可运营 Operator。

### 3.10 身份、密钥与最小权限（ADR-010）

| 机制 | 选择 | 理由 |
| --- | --- | --- |
| 工作负载身份 | **Workload Identity**（GKE KSA ↔ GSA） | 消除节点级默认 SA 的过大权限和 JSON key 文件；KSA `lakehouse/clickhouse` 映射到 `lakehouse-clickhouse` GSA，仅授予 GCS 只读 |
| 服务账号拆分 | **6 个 SA**：nodes / streaming / batch / orchestrator / scheduler / clickhouse | 每个组件独立身份，blast radius 最小；权限按真实调用链授予（见 `infra/iam.tf`）：如 orchestrator 仅能提交 Dataproc 且只能 impersonate batch SA |
| 密钥管理 | **Secret Manager 双 Secret**（写入密码、只读密码） | ClickHouse 密码不出现在 Git/Terraform state；`bootstrap.sh` 生成并写入版本；Dataflow 通过 `secretAccessor` 读取写入密码；运维 `make secrets` 同步到 K8s Secret |
| 读写账号分离 | ClickHouse `lakehouse`（写）与 `reader`（只读 profile） | 看板/CI/验证脚本使用只读账号，误写与权限扩散风险下降 |
| 人工访问 | `gcloud auth` / `kubectl` 受 IAM 与 master authorized networks 约束 | 生产应收紧 `master_authorized_cidrs`（默认 `0.0.0.0/0` 仅便于开发） |

**当前取舍（诚实记录）**：streaming 与 batch SA 对数据桶使用 `roles/storage.objectAdmin`（桶级），尚未细化为按前缀的条件 IAM；这在单桶、单环境部署下可接受，但生产多租户时应收紧为前缀级（例如通过不同 bucket 或 IAM Conditions）。详见 [05-security-architecture.md](05-security-architecture.md)。

### 3.11 供应链安全（ADR-011）

**约束**：不引入有 CVE 漏洞的开源包。现实中没有绝对“零 CVE”，做法是**减少依赖面 + 可检测 + 可阻断 + 快速升级**：

1. **托管优先**：Pub/Sub、Dataflow、Dataproc Serverless、GCS、BigLake、Workflows 由 Google 负责底层补丁，平台自管依赖只剩 ClickHouse 官方镜像与 Node/Python 少量库。
2. **镜像来源与固定**：`clickhouse/clickhouse-server:26.3`、`clickhouse/clickhouse-keeper:26.3` 官方镜像；`make pin-images` 解析 digest 写回 values，`check-images.py` 在 CI 中拒绝无 digest 的配置（当前未联网环境需先执行 pin；README 已记录）。Producer 示例 Dockerfile 建议以 `python:3.12-slim-bookworm` 固定 digest 并通过 `pip-compile --generate-hashes` 锁定。
3. **镜像扫描与准入**：Artifact Registry + Artifact Analysis 扫描；Terraform 变量 `enable_binary_authorization` 可开启 GKE Binary Authorization（项目单例策略强制）。启用前团队需先建立镜像签名/证明流程，默认关闭以免破坏现有部署，这是显式的可选安全控制。
4. **依赖扫描门禁**：CI 中对 `pipelines/streaming/requirements.txt` 运行 `pip-audit`（`make cve`），版本锁定在 `requirements.txt` 与 `producer/requirements.txt`；Python 代码尽量使用标准库（`transforms.py` 仅依赖标准库便于审计与单测）。
5. **IaC/CVE 基线**：`terraform fmt/validate`、`helm lint/template`、单元测试 30 个、`scripts/check-images.py` 均进 CI。
6. **运行时加固**：ClickHouse Pod 非 root（uid 101）、`seccompProfile: RuntimeDefault`、只读挂载配置、NetworkPolicy 仅允许 `10.0.0.0/8` 访问服务端口、最小权限 SA、无公网 IP 节点 + NAT。NetworkPolicy 与 GKE 私有节点降低横向移动与暴露面。

**代价**：digest 固定后升级需主动执行并跑回归；Binary Authorization 需要额外的签名流水线；依赖版本升级需要处理兼容性。

**重评触发条件**：组织统一镜像仓库/签名体系；必须满足特定合规框架（如需要 SBOM 生成、CIS benchmark 自动巡检）。

### 3.12 可观测性：Cloud Monitoring + GMP（ADR-013）

| 候选 | 运维 | GCP 集成 | 成本 | 结论 |
| --- | --- | --- | --- | --- |
| **Cloud Monitoring + GMP**（选定） | 托管、无状态 | Pub/Sub、Dataflow、GKE 指标原生；`PodMonitoring` 抓取 ClickHouse 9363 | 按指标量计费，与组合同平台 | 采用 |
| 自建 Prometheus + Grafana + Alertmanager | 需高可用、存储、升级 | 需额外集成与暴露 | 资源+人力 | 不选（当前规模） |
| 第三方 SaaS（Datadog 等） | 功能强 | 需 agent 与合同 | 成本高 | 备选（组织已有统一方案时） |

**选择理由**：核心告警（DLQ 非空、订阅积压）直接基于 Cloud Monitoring 的 Pub/Sub 指标，零额外组件；ClickHouse 通过 GMP `PodMonitoring` 抓取 9363 端口指标（生产 overlay 开启），保留原生 PromQL 查询体验；日志、指标、告警与 IAM 同一控制面。

**代价与缓解**：Cloud Monitoring 查询语言/看板定制能力弱于 Grafana；高基数指标成本需控制（ClickHouse 暴露的是有限 GMP 指标集）；`alert_notification_channel_ids` 为空时告警策略不会真正通知，生产必须绑定告警渠道。

### 3.13 事件契约：统一信封 + payload（ADR-012）

```json
{"event_id":"e-1","event_type":"page_view","ts":1734652800123,"source":"web","payload":{"order_id":"ord-1"}}
```

- **公共字段固定**：`event_id`（幂等键，≤256 字符）、`event_type`（≤128）、`ts`（秒/毫秒/ISO-8601 归一化为 UTC，≤毫秒精度）、`source`（≤64，缺省 `unknown`）、`payload`（≤1MB，对象确定性序列化或原样字符串）。
- **为什么 `payload` 存字符串而不是在平台层展开为强类型列**：
  1. 平台需承载多种 `event_type` 与持续演进的业务 schema；若每加一个字段就改 bronze/silver/ClickHouse DDL，会破坏“平台层稳定、业务层演进”的边界。
  2. 原始数据保持原样，便于回放与审计；离线层在需要时用显式 `StructType`（如 `orders_gold.py`）解析，未知字段可安全忽略；ClickHouse 用 `JSONExtract*` 在物化视图中按需提取（如订单示例）。
  3. 代价：ClickHouse 查询 `payload` 内字段需 JSON 解析，无法充分利用列存；因此高频查询的实体字段通过**物化视图物化到独立表**（`orders`、`order_paid`），兼顾灵活性与性能。
- **校验边界**：`transforms.py` 仅做契约与安全边界校验（必填、类型、长度、UTF-8/JSON）；业务级不变量由下游/data quality 检查（如 Gold 门禁、`verify_e2e.sh` 零金额检查）。`transforms.py` 使用标准库实现，集中单测覆盖边界。

### 3.14 刻意不引入的组件

| 未引入 | 原因 | 何时需要 |
| --- | --- | --- |
| Kafka | Pub/Sub 已满足缓冲/重试/DLQ；避免 ZK/KRaft、broker 扩容与补丁运维 | 需要 >7 天日志重放、Kafka 协议生态、多团队独立消费组 |
| Airflow / Composer | 编排需求简单可被一个 Workflows 复用；避免常驻环境费用 | 作业数/依赖复杂度显著上升、需要复杂回填与调度视图 |
| ClickHouse Operator | 当前规模自研 Chart 足够且无额外 CRD 依赖 | 集群规模扩大、需要自动扩缩/rebalance/升级编排 |
| 自建 Prometheus/Grafana | Cloud Monitoring 原生覆盖核心指标与 GMP 抓取 | 需要跨云统一观测或高度定制看板 |
| Hive Metastore / Nessie | BigLake 托管 REST catalog 足够 | 多团队数据分支治理或跨云 catalog |
| 自建 ClickHouse 备份系统 | 湖存储是事实源，ClickHouse 可重建；`docs/operations.md` 提供快照/备份方案 | 要求精确到秒的 ClickHouse RPO 且回灌时间不可接受 |

## 4. 备选架构对比（整体方案视角）

除了逐组件选型，整体架构也存在几种典型替代方案：

| 整体方案 | 构成 | 优势 | 劣势 | 本仓库取舍 |
| --- | --- | --- | --- | --- |
| **A. 混合湖仓 + 自建实时服务（当前）** | GCS+Iceberg + Pub/Sub/Dataflow + ClickHouse on GKE | 实时查询性价比高、数据开放、成本可控、托管为主 | 需运维 ClickHouse 集群；批流两套计算引擎 | **采用** |
| B. 全托管 Serverless（Pub/Sub + Dataflow → BigQuery；GCS 仅归档） | 无 ClickHouse | 运维最少、扩缩省心 | 高并发秒级看板按扫描计费成本难控；数据湖/开放格式需额外同步；点查与细粒度状态表成本高 | 作为补充：BigQuery 可直读 Iceberg 做离线分析 |
| C. 纯 Lamba on Spark（Dataproc 集群跑流批 + Hive/Iceberg） | Spark Structured Streaming + Spark batch + Iceberg | 单一引擎栈、团队熟悉 | 集群常驻成本、流延迟与运维复杂度高、扩缩慢 | 不选 |
| D. 开源全家桶自建（Kafka + Flink + Trino + Hive + Airflow） | 自管多组件 | 能力全面、避免锁定 | CVE/运维/值班面积巨大，不满足低成本和小团队假设 | 不选 |

**为什么 A 最符合约束**：它把“需要大量计算/弹性的部分”（流处理、批处理、元数据、消息）交给托管服务，把“成本敏感且查询密集的实时服务”放在可控的 ClickHouse 自建集群上；同时用开放格式（Parquet/Iceberg）保留未来向 B/C 演进或混合使用的可能。

## 5. 何时重新评估（汇总触发条件）

```mermaid
flowchart TD
    T1["数据量/事件速率增长到当前 10x"] --> Q1{"瓶颈位置?"}
    Q1 -->|"ClickHouse CPU/存储/parts"| A1["扩 shard/节点、调 TTL、物化视图预聚合<br/>或评估 StarRocks/ClickHouse Cloud"]
    Q1 -->|"Dataflow 成本/延迟"| A2["调窗口/批次/worker、拆分订阅<br/>或评估 Flink/Spark Streaming"]
    Q1 -->|"批处理时长/成本"| A3["调 Spark 资源/分区策略<br/>或评估 Dataproc 集群/BigQuery"]
    Q1 -->|"对象存储费用/请求"| A4["检查小文件、生命周期、分层策略与取回模式"]

    T2["作业数量与依赖复杂度上升"] --> Q2{"超过 20-50 个作业<br/>且需要复杂回填?"}
    Q2 -->|"是"| B1["评估 Composer/Airflow<br/>或保留 Workflows 但拆分领域工作流"]
    Q2 -->|"否"| B2["保持 Workflows 复用"]

    T3["需要 >7 天消息回放/多消费组/Kafka 生态"] --> C1["评估 Confluent Cloud / 自建 Kafka<br/>或强化 bronze 重放工具链"]

    T4["合规/多租户/多环境要求"] --> D1["独立项目 + IAM[]条件 + 前缀级权限<br/>+ Binary Authorization + 自动签名"]
    T4 --> D2["跨区域 DR：GCS 双区域 + ClickHouse 跨区副本/重建"]

    T5["团队规模/值班能力变化"] --> Q5{"是否有 7x24 SRE?"}
    Q5 -->|"无"| E1["ClickHouse Cloud 或托管 OLAP 替代自建集群"]
    Q5 -->|"有"| E2["可引入 Operator 降低人工运维"]
```

## 6. 相关文档

- 系统全貌与约束：[01-system-overview.md](01-system-overview.md)
- 数据模型与契约设计：[03-data-architecture.md](03-data-architecture.md)
- 可靠性与成本的量化模型：[04-reliability-scalability-cost.md](04-reliability-scalability-cost.md)
- 安全架构：[05-security-architecture.md](05-security-architecture.md)
- ADR 决策记录：[adr/README.md](adr/README.md)
- 运维与安全落地手册：[docs/operations.md](../operations.md)、[docs/security.md](../security.md)
- 培训课程（含各技术的深入原理与架构图）：[docs/training/README.md](../training/README.md)
