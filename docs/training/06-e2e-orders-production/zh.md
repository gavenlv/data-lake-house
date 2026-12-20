# 06 · 端到端生产实例：跨境电商订单实时分析平台

> 从 0 到专家的综合实战课程（中文版）
> English version: [en.md](en.md)
> 适用仓库：`data-lake-house`（GCP Lakehouse 可部署脚手架）
> 配套代码：[examples/orders-realtime/](../../../examples/orders-realtime/README.md)（Producer、ClickHouse 订单建模、Iceberg gold 作业、只读账号校验脚本、GKE Deployment）
> 前置课程：[01 Iceberg](../01-iceberg/zh.md)、[02 ClickHouse](../02-clickhouse/zh.md)、[03 流式管道](../03-streaming-pubsub-dataflow/zh.md)、[04 批处理](../04-batch-spark-dataproc/zh.md)、[05 平台工程](../05-platform-gcp-gke-terraform/zh.md)

本课程把仓库中的全部技术串成一条可在真实 GCP 项目里从零跑通、并可长期运营的生产链路：

**订单事件 Producer → Pub/Sub → Dataflow（Apache Beam）→ GCS bronze Parquet + ClickHouse on GKE（订单状态表 / 支付事实表 / 物化视图）→ Dataproc Serverless PySpark → Iceberg silver/gold（BigLake REST Catalog）→ Cloud Workflows → 只读账号端到端校验**。

与前面五门单点课程不同，本课程的重点不是“某个组件怎么用”，而是**组件之间的契约、语义与责任边界**：同一批事件如何在秒级服务层与离线事实层各自保证幂等、迟到与乱序如何处理、如何证明整条链路真的正确、如何扩容与估算成本、出错时如何按剧本恢复。所有代码、SQL、Terraform、Makefile 片段均取自仓库本体；凡属“通用能力 / 扩展建议”的内容都会显式标注。

---

## 0. 课程导读

### 0.1 你会学到什么

| 章节 | 主题 | 学习成果 |
| --- | --- | --- |
| 1 | 业务背景与生产目标 | 能把业务诉求翻译成 SLO、容量假设与可验证的数据质量不变量，并说清“生产级”与“Demo”的差别 |
| 2 | 全链路架构 | 能画出并讲清热路径 / 批路径 / 维护路径 / 元数据 / 网络 / 可观测的完整拓扑与每一跳的归属 |
| 3 | 数据契约与事件状态机 | 能定义事件契约、`event_id` 命名与 ordering key，解释版本与乱序处理，并说清每层的 at-least-once 责任 |
| 4 | ClickHouse 实时服务层 | 能逐行解释订单表 / 支付事实表 / 物化视图 DDL，理解 `FINAL` 语义与代价、跨 shard 边界与查询模式 |
| 5 | 流式链路 | 能剖析生产级 Producer 的批量、流控、背压与优雅退出，理解现有 Dataflow 管道的延迟分解与调优点 |
| 6 | 离线 Gold 链路 | 能剖析 `orders_gold.py` 的去重、显式 Schema、条件聚合、质量门禁、MERGE 幂等与读回校验 |
| 7 | 端到端运行手册 | 能从干净环境按顺序完成部署、生产、校验、Gold 与维护，并对每一步的预期结果心中有数 |
| 8 | 生产部署形态 | 能把 Producer 以极小权限、加固容器、可灰度方式部署到 GKE，并说明高可用与发布策略 |
| 9 | 可观测性、告警与数据质量 | 能定义 SLI/SLO、看懂现有告警映射、设计跨层对账与补充校验 |
| 10 | 容量规划、性能调优与成本 | 能用公式推导 worker、shard、副本、PVC 与成本量级，并给出扩容流程与权衡 |
| 11 | 可靠性演练 | 能按 Playbook 执行 6 类故障注入，判断爆炸半径、检测手段与恢复路径 |
| 12 | 数据治理与安全 | 能解释读写分离、密钥治理、PII 处理、最小权限与镜像供应链 |
| 13 | 演进路线与专家思考 | 能针对多币种、Exactly-Once、CDC、DR、回流、BI、契约治理做出架构判断 |
| 14 | 实验、自测与速查 | 完成 6 个 Lab，用 15 道自测题检验掌握程度，随手查到命令与官方链接 |

### 0.2 为什么这是生产实例而不是 Demo

| 维度 | 常见 Demo | 本实例 |
| --- | --- | --- |
| 数据生产 | 手写 `gcloud pubsub topics publish` 发几条假数据 | 与生产客户端一致的 Producer：批量、ordering key、`BLOCK` 流控背压、回调统计、SIGTERM 优雅退出、可复现的完整订单生命周期 |
| 事件建模 | 一张扁平事件表，查询即结果 | 通用事件表 + 同 shard 物化视图派生出“订单最新状态表”和“支付事实表”，区分状态与事实 |
| 幂等 | 假设“不会重复” | 每一层都显式处理 at-least-once：`ReplicatedReplacingMergeTree` + `FINAL`、批内按 `event_id` 去重、Iceberg `MERGE INTO`、gold 按维度键 MERGE |
| 延迟数据 | 不考虑迟到 / 乱序 | 状态表按版本列（事件时间）取最新，与到达顺序无关；批处理用 lookback 窗口容忍延迟 |
| 质量门禁 | 看板有数就算成功 | 空输入默认失败（`--allow-empty` 才放行）、零金额不变量、新鲜度阈值、终态订单数等待、读回校验 |
| 校验方式 | 用管理员账号手工 SELECT | 只读账号 `reader` + 可重复执行的校验脚本，失败即非零退出 |
| 生产部署 | 无 | GKE Deployment + Workload Identity 最小权限、非 root、只读根文件系统、drop ALL caps、优雅终止 |
| 运维 | 无 | 巡检 SQL、告警策略、密钥轮换、扩容流程、故障 Playbook、成本估算 |

### 0.3 前置条件与统一环境变量

前置条件（按根 [README.md](../../../README.md) 的“快速开始”完成基础设施与流式作业部署）：

- 已执行 `make tf-apply`、`make bootstrap`、`make pin-images`、`make helm-install`、`make ddl`、`make stream-deploy`。
- 本地已安装 `gcloud`、`kubectl`、`helm`、`terraform`、Python 3.12；已安装 `examples/orders-realtime/producer/requirements.txt`（`google-cloud-pubsub==2.44.1`）以运行 Producer。
- 需要动手的故障演练只在 **dev** 环境执行，并确保现场可恢复。

后续所有命令假设已导出（按需替换项目 ID 与区域）：

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET=${PROJECT_ID}-lakehouse-${ENVIRONMENT}
export TOPIC=lakehouse-${ENVIRONMENT}-events-raw
export WAREHOUSE="bl://projects/${PROJECT_ID}/catalogs/lakehouse"

# 写入账号密码（仅运维/实验使用；BI 与校验脚本请用 reader 账号）
export CH_PW="$(gcloud secrets versions access latest --secret lakehouse-${ENVIRONMENT}-clickhouse-password --project "$PROJECT_ID")"
export CH_READER_PW="$(gcloud secrets versions access latest --secret lakehouse-${ENVIRONMENT}-clickhouse-reader-password --project "$PROJECT_ID")"

# 只读查询函数（与 examples/orders-realtime/verify_e2e.sh 一致）
ch_reader() {
  kubectl -n lakehouse exec -i clickhouse-server-0 -- \
    clickhouse-client --user reader --password "$CH_READER_PW" --format PrettyCompact --query "$1"
}
```

### 0.4 仓库文件地图

```mermaid
flowchart LR
    subgraph EX["examples/orders-realtime"]
        P1["producer/order_event_producer.py<br/>生产级事件发布器"]
        P2["producer/Dockerfile<br/>producer/requirements.txt"]
        P3["k8s/producer-deployment.yaml<br/>GKE 持续流量部署"]
        S1["sql/001_orders_schema.sql<br/>订单表 / 支付事实表 / 物化视图"]
        S2["sql/002_dashboard_queries.sql<br/>实时看板与质量查询"]
        G1["pipelines/orders_gold.py<br/>Iceberg silver → gold 作业"]
        V1["verify_e2e.sh<br/>只读账号端到端校验"]
    end
    subgraph CORE["仓库核心代码"]
        C1["pipelines/streaming/ingest.py<br/>pipelines/streaming/transforms.py"]
        C2["pipelines/batch/bronze_to_iceberg.py<br/>pipelines/batch/iceberg_maintenance.py"]
        C3["sql/clickhouse/001_init.sql<br/>charts/clickhouse/values.yaml"]
        C4["infra/*.tf 与 infra/workflows/submit_batch.yaml"]
        C5["Makefile 的 e2e / gold / maintenance 目标"]
    end
    P1 --> C1
    S1 --> C3
    S2 --> C3
    G1 --> C2
    G1 --> C4
    V1 --> S1
    C5 --> P1
    C5 --> G1
    C5 --> V1
```

仓库已经把订单实例接入日常工具链：

- `make e2e-schema`、`make publish-example`、`make e2e-produce`、`make e2e-verify [E2E_ARGS="--wait"]`、`make gold-run [GOLD_DATE=YYYY-MM-DD]`、`make e2e-run`；
- 校验脚本 [`examples/orders-realtime/verify_e2e.sh`](../../../examples/orders-realtime/verify_e2e.sh) 只读账号 `reader` 执行（详见第 7 章）；
- 运维手册 [docs/operations.md](../../../docs/operations.md) 与安全治理 [docs/security.md](../../../docs/security.md) 中的通用流程同样适用于本实例。

---

## 1. 业务背景与生产目标

### 1.1 业务场景

某跨境电商平台在多个国家（US / DE / GB / JP / SG）通过三条渠道（web / app / marketplace）销售商品。订单在全生命周期中会产生一组业务事件：下单、支付、发货签收、退款、取消。业务方有四类诉求：

1. **实时运营看板**：最近 5 分钟按国家 / 渠道的支付 GMV、最近 1 小时订单漏斗、订单状态分布、实时摄入吞吐与新鲜度——秒级到分钟级可见。
2. **订单状态追踪**：客服与风控需要按 `order_id` 看到订单“最新状态”（是否已支付、是否已发货、是否已退款），允许秒级延迟，但不允许“回退到旧状态”。
3. **每日财务与经营指标**：按 UTC 自然日、国家、渠道汇总订单数（创建 / 支付 / 取消 / 退款 / 签收）、支付金额、退款金额、去重买家数，供财务对账与运营复盘；要求**可重跑、可回刷、幂等**。
4. **数据质量可证明**：已支付订单金额必须大于 0、已支付/已取消订单状态一致、实时层与离线层对同一口径的结果能够对账。

```mermaid
flowchart LR
    subgraph BIZ["业务系统（事件生产者）"]
        OMS["订单服务<br/>order_created"]
        PAY["支付服务<br/>order_paid"]
        WMS["履约服务<br/>shipment_delivered"]
        CS["售后 / 支付回调<br/>order_refunded / order_cancelled"]
    end
    BIZ -->|"统一事件契约 JSON"| PS["Pub/Sub topic<br/>lakehouse-dev-events-raw"]
    PS --> HOT["热路径（秒级）<br/>Dataflow → ClickHouse"]
    PS --> BRONZE["落地链路<br/>Dataflow → GCS bronze Parquet"]
    BRONZE --> COLD["离线链路（每日）<br/>Dataproc → Iceberg silver / gold"]
    HOT --> DASH["实时 GMV 看板 / 漏斗 / 状态追踪"]
    HOT --> VER["端到端校验（只读账号）"]
    COLD --> FIN["财务结算 / 运营复盘 / 补数回刷"]
    DASH -.->|"同口径对账"| FIN
```

### 1.2 生产目标：SLO / SLA 表

下表的指标与阈值均可通过仓库现有工具或少量补充 SQL 度量；“现有校验”一列标注了实例内已内置的对应检查。

| 类别 | 指标（SLI） | 目标（SLO） | 度量方式 | 现有校验 / 告警 |
| --- | --- | --- | --- | --- |
| 接入新鲜度 | 事件 `ts` 到在 ClickHouse 可查的端到端延迟 | P95 ≤ 15 s；长尾 ≤ 120 s | `dateDiff('second', max(ts), now64(3))`；Dataflow System Lag | `verify_e2e.sh` 新鲜度阈值 120 s；Dataflow 控制台 System Lag |
| 接入完整性 | 成功处理的 Pub/Sub 消息占比 | ≥ 99.99%；死信占比 < 0.01% | 死信文件数 / 事件总数；DLQ 订阅积压 | `infra/monitoring.tf` 的 DLQ>0 告警 |
| 积压 | 流式订阅未确认消息数 | 常态 < 1,000，持续 5 分钟 > 10,000 即告警 | `pubsub.googleapis.com/subscription/num_undelivered_messages` | `infra/monitoring.tf` 的 `stream_backlog_alert_threshold`（默认 10000/5 分钟） |
| 查询延迟 | 5 分钟 GMV 看板查询（单 shard 分组） | P95 ≤ 2 s | `system.query_log` 的 `query_duration_ms` | 日常巡检 SQL（[docs/operations.md](../../../docs/operations.md) §1） |
| 写入可靠性 | ClickHouse 插入失败率 | < 0.1% | `ClickHouseProfileEvents_FailedInsertQuery` | 生产 overlay 的 `PodMonitoring`（9363 `/metrics`） |
| 订单状态正确性 | 终态订单（delivered/refunded/cancelled）全部到达 | 100% 于订单产生后 60 s 内 | 终态计数等待 | `verify_e2e.sh --wait`（超时 `WAIT_TIMEOUT`，默认 180 s） |
| 金额不变量 | 已支付 / 已发货 / 已退款订单金额 = 0 的数量 | 必须为 0 | `002_dashboard_queries.sql` 查询 6 | `verify_e2e.sh` 第 4 步 |
| 离线 Gold 完成时间 | 每日 bronze→silver 批处理（默认 UTC 02:15 调度）+ gold 生成 | UTC 04:00 前完成率 ≥ 99% | `gcloud workflows executions list`；Dataproc batch 时长 | 每日调度（`batch_schedule`）；gold 需按需触发（见 §6.5 与 §13） |
| Gold 数据质量 | 空输入静默成功 | 0 次（默认失败） | 作业退出码 | `orders_gold.py` 质量门禁（`--allow-empty` 关闭） |
| 可用性 | 看板查询可用性 | 月度 99.9% | ClickHouse Service / Pod 就绪与查询成功率 | 生产 overlay PDB `minAvailable: 2`（2 shard × 2 replica） |
| 跨层对账 | 同一 UTC 日 gold `orders_paid` 与 ClickHouse `order_paid` 去重订单数差异 | < 0.5%（日终稳定后） | 对账 SQL（§9.6） | 扩展项（本仓库未内置） |

> SLA 约定（对业务方的承诺）通常比内部 SLO 更保守：例如内部 SLO 是新鲜度 P95 ≤ 15 s，对看板用户承诺“数据延迟 ≤ 1 分钟”；内部 Gold SLO 是 UTC 04:00 完成，对财务承诺“09:00 前可对账”。SLO 不达标时按 §11 的 Playbook 处置。

### 1.3 容量假设与背推计算

假设（用于本课程全部容量与成本推导，生产需以真实流量校准）：

| 假设项 | 取值 | 说明 |
| --- | --- | --- |
| 日均订单 | 2,000,000 单/日 | 大促日按 2× 估算 |
| 取消率 `--cancel-rate` | 2% | Producer 默认 |
| 退款率 `--refund-rate` | 5% | Producer 默认 |
| 国家分布 | US 40% / DE 20% / GB 15% / JP 15% / SG 10% | Producer `COUNTRIES` |
| 渠道分布 | web 55% / app 35% / marketplace 10% | Producer `CHANNELS` |
| 客单价 | 对数正态(9.2, 0.8)，截断 $5–$20,000，均值 ≈ $136 | Producer `amount_cents`（单位：分） |
| 峰值系数 | 5× 日均（峰值订单 350 单/s） | 大促 + 晚间高峰 |
| 单事件 JSON 大小 | ≈ 300 B | 含字段名、`order_id`、`user_id` 等 |
| Pub/Sub 计费最小单元 | 1 KB/条 | 小于 1 KB 按 1 KB 计费 |
| 每月小时数 | 730 h | 成本估算 |

**每单事件数（期望值）**：

```text
E[events/order] = 1 (created)
                + 2% × 1 (cancelled)
                + 98% × [ 1 (paid) + 1 (delivered) + 5% × 1 (refunded) ]
                = 1 + 0.02 + 0.98 × 2.05
                = 3.029 ≈ 3.03
```

即“每单约 3 个事件”。事件构成（日）：`order_created` 2,000,000、`order_paid` 1,960,000、`shipment_delivered` 1,960,000、`order_cancelled` 40,000、`order_refunded` 98,000，合计 **6,058,000 ≈ 6.06M 事件/日**。

**速率**：

```text
平均事件速率 = 6.06M / 86,400 s ≈ 70 events/s
峰值订单速率 = 200 万单/日 × 5× / 86,400 ≈ 116 单/s（按全天均匀放大）
             更贴近真实：峰值小时占日量 20% → 2M × 20% / 3600 ≈ 111 单/s
             本课程取“运营峰值 350 单/s”（含大促瞬时尖峰）
峰值事件速率 = 350 × 3.03 ≈ 1,060 events/s
峰值 Pub/Sub 吞吐（按 1 KB 计费单元）= 1,060 × 1 KB ≈ 1.06 MB/s
```

**单日 GMV 量级**（用于理解数据含义，不参与存储计算）：支付订单 1.96M × 均值 $136 ≈ **$2.7 亿/日**。

**GCS bronze Parquet（Zstd）日增**：

```text
原始 JSON 日流量 = 6.06M × 300 B ≈ 1.82 GB/日
列式 + Zstd（event_id / event_type / ts / source / payload 五列，
payload 为高基数 JSON 字符串，压缩比约 2.5–3.5×）
→ 落盘约 80–120 B/行，取 100 B/行 → 6.06M × 100 B ≈ 606 MB/日
保守取 150 B/行 → ≈ 909 MB/日
结论：bronze 日增约 0.6–1.0 GB；文件数 ≈ 60 s 窗口 × 1,440 窗口/日 × 1 shard ≈ 1,440 个/日（空窗口不落文件）
90 天 bronze ≈ 54–90 GB；1 年 ≈ 220–365 GB
```

存储桶生命周期（[infra/storage.tf](../../../infra/storage.tf)）会自动把 `bronze/` 前缀 30 天后转 Nearline、90 天后转 Coldline，`temp/` 前缀 7 天删除。

**ClickHouse 90 天 TTL 容量（逻辑压缩后 / 物理含副本）**：

| 表 | 日增行数 | 90 天行数 | 单行压缩估算 | 逻辑大小 | 物理（生产 2 shard × 2 replica） |
| --- | --- | --- | --- | --- | --- |
| `events_local` | 6.06M（重放 ×1.2 计入 ~7.3M） | ~545M（含重放 ~655M） | 90–130 B | 60–85 GB | ~2× ≈ 120–170 GB |
| `orders_local` | 6.06M 次插入，合并后 2M 唯一订单 | 合并前多版本约 1.5–2.5× | 50–70 B | 20–35 GB | ~2× ≈ 40–70 GB |
| `order_paid_local` | 1.96M | 176M | 40–60 B | 7–11 GB | ~2× ≈ 14–22 GB |
| 合计 + 合并临时空间（×1.5 峰值） | — | — | — | 约 90–130 GB | 每 Pod 约 110–160 GB |

结论：生产 overlay 的 `server.storage: 500Gi` 有约 3 倍余量；开发默认 `1 shard × 1 replica`、`100Gi` 足够跑通实例（几天数据只有几百 MB）。TTL 只定义在 `events_local` 上（`TTL toDateTime(ts) + INTERVAL 90 DAY DELETE`），`orders`/`order_paid` 由 MV 派生但**没有 TTL**——这是需要知晓的设计差异（见 §4.6 与 §13）。

**Iceberg silver / gold**：silver 去重后按 `days(ts)` 分区，日增 ≈ 0.6–1.0 GB（与 bronze 同量级，去重率极低因为事件 `event_id` 唯一）；1 年约 220–365 GB。gold 表按 `metric_date` 分区，每天最多 5 国家 × 3 渠道 = **15 行**，几乎不占存储。

**Dataflow workers**：峰值 1,060 events/s；单 worker（`n1-standard-2`，2 vCPU）在解析 + 64 桶 HTTP 写入 + Parquet 编码混合负载下经验吞吐约 300–600 events/s → 峰值需要 2–4 个 worker。仓库默认 `STREAM_MAX_WORKERS ?= 2` 是开发值，生产建议 `STREAM_MAX_WORKERS=4`（或换 `n2-standard-4` 后重新评估，见 §5.4 与 §10.1）。

**ClickHouse shard / replica**：写入峰值约 32 次批量 insert/s（64 桶 × 2 s 缓冲定时器触发，见 §5.4），每 shard 约 16 次/s、每次 30–70 行；查询以近 5 分钟 / 1 小时窗口内的聚合为主，单 shard 可承受。生产取 **2 shard × 2 replica**（4 个 server Pod）+ 3 个 Keeper Pod：副本提供 HA 与读扩展，shard 提供写并行与横向扩展，代价是跨 shard 聚合与（见 §4.6）状态表的跨 shard 去重边界。

### 1.4 从容量假设到架构约束

```mermaid
flowchart TD
    A["业务输入<br/>200 万单/日, 峰值 350 单/s"] --> B["事件展开 ×3.03<br/>6.06M 事件/日, 峰值 1,060 events/s"]
    B --> C{"需要秒级查询?"}
    C -->|"是"| D["实时服务层<br/>ClickHouse 2 shard × 2 replica"]
    C -->|"持久化 + 可重算"| E["bronze Parquet<br/>60s 窗口, Zstd, 生命周期降冷"]
    D --> F["容量推导: 4 Pod × 500Gi PVC<br/>Keeper 3 副本, PDB minAvailable=2"]
    E --> G["离线层: Dataproc Serverless<br/>每日 lookback 24h → Iceberg silver"]
    G --> H["Gold: 每日 15 行<br/>按 metric_date 分区, MERGE 幂等"]
    B --> I["流处理: Dataflow<br/>STREAM_MAX_WORKERS=4, n2-standard-4"]
    I --> D
    I --> E
```

---

## 2. 全链路架构（图文）

### 2.1 端到端架构图

```mermaid
flowchart TB
    subgraph PROD["事件生产层"]
        P1["生产级 Producer<br/>examples/orders-realtime/producer"]
        P2["GKE 持续流量 Producer<br/>k8s/producer-deployment.yaml<br/>2 副本 × 100 单/s"]
        P3["人工 / 压测脚本<br/>make e2e-produce"]
    end

    subgraph PS["Pub/Sub（托管）"]
        T1["topic<br/>lakehouse-dev-events-raw"]
        SUB["subscription<br/>lakehouse-dev-events-stream<br/>ack 60s / 保留 7d / 重试 5 次"]
        TDLQ["topic<br/>lakehouse-dev-events-dlq"]
        SDLQ["subscription<br/>lakehouse-dev-events-dlq-sub"]
    end

    subgraph DF["Dataflow（托管, 私有 VPC 子网）"]
        PIPE["ingest.py 流式作业<br/>lakehouse-dev-stream-ingest"]
        PARSE["ParseFn<br/>契约校验 + 侧输出 dead_letter"]
        BRONZE_W["FixedWindows 60s<br/>WriteToParquet Zstd"]
        CH_W["FixedWindows 4s + GroupIntoBatches<br/>ClickHouseWriter insert_distributed_sync=1"]
    end

    subgraph GCS["GCS 数据桶（gs://PROJECT_ID-lakehouse-dev）"]
        BZ["bronze/events/events-*.parquet"]
        DL["deadletter/events/dead-letter-*.jsonl"]
        TMP["temp/streaming, temp/staging"]
        ICE["lakehouse/ Iceberg 表文件"]
    end

    subgraph GKE["GKE 集群 lakehouse（单可用区, 私有节点）"]
        CH["ClickHouse<br/>2 shard × 2 replica + 3 Keeper<br/>Internal LB :8123 / :9000"]
        PRODPOD["orders-producer Deployment<br/>namespace lakehouse"]
    end

    subgraph CHDB["ClickHouse 实时服务层"]
        EV["lakehouse.events<br/>Distributed → events_local"]
        ORD["lakehouse.orders<br/>Distributed → orders_local"]
        PAID["lakehouse.order_paid<br/>Distributed → order_paid_local"]
        MV["mv_events_to_orders<br/>mv_events_to_order_paid"]
    end

    subgraph ORCH["编排与批处理"]
        SCH["Cloud Scheduler<br/>每日 02:15 UTC<br/>每周日 03:00 UTC"]
        WF["Cloud Workflows<br/>lakehouse-dev-spark-batch"]
        DP["Dataproc Serverless PySpark"]
        SILVER["lakehouse.silver.events<br/>Iceberg 按天分区"]
        GOLD["lakehouse.gold.daily_order_metrics<br/>Iceberg 按 metric_date 分区"]
    end

    META["BigLake Metastore<br/>Iceberg REST Catalog"]
    SM["Secret Manager<br/>lakehouse-dev-clickhouse-password<br/>lakehouse-dev-clickhouse-reader-password"]
    MON["Cloud Monitoring<br/>Pub/Sub DLQ / 积压告警<br/>GMP PodMonitoring"]
    BI["BI / 看板（reader 只读账号）"]

    P1 --> T1
    P2 --> T1
    P3 --> T1
    T1 --> SUB
    SUB --> PIPE
    T1 -.->|"5 次投递失败"| TDLQ
    TDLQ --> SDLQ
    PIPE --> PARSE
    PARSE -->|"主输出"| BRONZE_W
    PARSE -->|"死信侧输出"| DL
    PARSE --> CH_W
    BRONZE_W --> BZ
    CH_W -->|"HTTP 8123, 密码读自 SM"| CH
    CH --> EV
    EV --> MV
    MV --> ORD
    MV --> PAID
    SM -.->|"secretAccessor"| CH_W
    SM -.->|"make secrets → K8s Secret"| CH
    BZ --> DP
    SCH --> WF --> DP
    DP --> SILVER --> GOLD
    SILVER --- META
    GOLD --- META
    ICE --- META
    ICE --- SILVER
    ORD --> BI
    PAID --> BI
    EV --> BI
    MON -.-> SUB
    MON -.-> CH
    PRODPOD -.-> T1
```

读图要点：

- **两条落地路径共用同一个解析结果**：`ParseFn` 成功输出同时进入 bronze（60 s 窗口 Parquet）与 ClickHouse（4 s 窗口批量插入）；解析失败走 `dead_letter` 侧输出到 GCS，**不阻塞主链路**。
- **Pub/Sub DLQ 与 GCS deadletter 是两种不同的死信**：前者由订阅的 `dead_letter_policy` 触发（消息未 ack 且达到 `max_delivery_attempts = 5`），后者由应用层 `ParseError` 触发（消息已被 Dataflow ack）。见 §3.4。
- **ClickHouse 是派生服务层**：真相在 bronze + Iceberg；ClickHouse 里的 `events` 有 90 天 TTL，丢失可回灌。
- **`orders`/`order_paid` 由物化视图在 ClickHouse 内部从 `events_local` 派生**，不经过 Dataflow 二次写入。
- **离线 gold 依赖 silver**：silver 由“每日 bronze→silver”作业写入，gold 作业读取 silver 并按天聚合（§6.5 说明依赖顺序）。
- **编排**：同一个通用工作流 `submit_batch.yaml` 被每日批处理、每周维护复用，gold 通过 `make gold-run` 传入 `GOLD_WORKFLOW_DATA` 复用同一工作流。

### 2.2 每一跳的职责、归属与契约

| 跳 | 组件 | 职责（做什么） | 不负责（边界） | 责任方 / 账号 | 关键配置位置 |
| --- | --- | --- | --- | --- | --- |
| 1 | 业务 Producer | 生成订单生命周期事件、按 `order_id` 设置 ordering key、批量与流控、失败重试/计数、优雅退出 | 不做状态计算、不写任何下游存储 | 业务团队；GKE 形态用 GSA `orders-producer`（仅 `roles/pubsub.publisher`） | [producer/order_event_producer.py](../../../examples/orders-realtime/producer/order_event_producer.py)、[k8s/producer-deployment.yaml](../../../examples/orders-realtime/k8s/producer-deployment.yaml) |
| 2 | Pub/Sub topic / subscription | 持久化缓冲（保留 7 天）、拉取分发、重试退避（1–60 s）、5 次失败转 DLQ | 不做内容校验、不懂业务状态 | 托管；`infra/pubsub.tf` | topic `lakehouse-<env>-events-raw`、订阅 `lakehouse-<env>-events-stream`、DLQ `lakehouse-<env>-events-dlq` |
| 3 | Dataflow `ParseFn` | UTF-8/JSON/必填字段/长度校验、`ts` 归一化、`payload` 紧凑序列化、失败侧输出 | 不做业务语义校验（例如 `order_id` 是否为空） | 平台团队；SA `lakehouse-streaming` | [pipelines/streaming/transforms.py](../../../pipelines/streaming/transforms.py)、[pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py) |
| 4 | GCS bronze | 原始事件列式持久化（可重算）、死信样本、Dataflow 临时目录 | 不去重、不分区、不做业务聚合 | 平台团队；桶 `gs://<project>-lakehouse-<env>` | [infra/storage.tf](../../../infra/storage.tf)、`ingest.py` 的 `WriteToParquet` / `WriteToText` |
| 5 | ClickHouse 实时层 | 提供 `events` 明细、`orders` 最新状态、`order_paid` 支付事实与秒级查询 | 不做历史全量存储（90 天 TTL）、不做离线精确对账 | DBA / 平台团队；写入账号 `lakehouse`，只读账号 `reader` | [sql/clickhouse/001_init.sql](../../../sql/clickhouse/001_init.sql)、[examples/orders-realtime/sql/001_orders_schema.sql](../../../examples/orders-realtime/sql/001_orders_schema.sql)、[charts/clickhouse/values-prod.yaml](../../../charts/clickhouse/values-prod.yaml) |
| 6 | 每日批处理 `bronze_to_iceberg.py` | 读取最近 `lookback-hours` 修改的 bronze 文件、批内按 `event_id` 去重（保留 `ts` 最新）、`MERGE INTO` silver（仅 `source.ts >= target.ts` 才更新） | 不做跨天聚合 | 平台团队；SA `lakehouse-batch` | [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) |
| 7 | 每周维护 `iceberg_maintenance.py` | `rewrite_data_files`（binpack，目标 128 MB）+ `expire_snapshots`（保留 7 天 / 最近 5 个快照） | 不改数据内容 | 平台团队 | [pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) |
| 8 | Gold 作业 `orders_gold.py` | 读 silver 某 UTC 日事件、按 `event_id` 去重、显式 payload Schema 解析、按国家/渠道条件聚合、空输入质量门禁、`MERGE INTO` gold、读回校验 | 不做跨日累计（扩展项）、不算退款净 GMV（只给 paid/refund 金额） | 平台 / 数据团队 | [examples/orders-realtime/pipelines/orders_gold.py](../../../examples/orders-realtime/pipelines/orders_gold.py) |
| 9 | Cloud Workflows + Scheduler | 提交 Dataproc Serverless batch 并轮询到完成；定时触发每日批处理 / 每周维护 | 不实现业务逻辑 | SA `lakehouse-orchestrator` / `lakehouse-scheduler` | [infra/orchestration.tf](../../../infra/orchestration.tf)、[infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) |
| 10 | BigLake Metastore REST Catalog | Iceberg 元数据（表、快照、分区）、vended credentials | 不存数据文件 | SA `lakehouse-batch`（`roles/biglake.editor`） | `make bootstrap` 的 `gcloud biglake iceberg catalogs create` |
| 11 | Secret Manager | 保存 ClickHouse 读写账号密码版本 | 不再是“密码的唯一副本”：K8s Secret 与 Dataflow worker 内存中也有 | 平台团队；仅 `lakehouse-streaming` 有写入密码的 `secretAccessor` | [infra/storage.tf](../../../infra/storage.tf)、[infra/iam.tf](../../../infra/iam.tf) |
| 12 | Cloud Monitoring | Pub/Sub DLQ / 积压告警、GMP 抓取 ClickHouse 9363 `/metrics` | 不自动修复 | 平台团队；通知渠道由 `alert_notification_channel_ids` 注入 | [infra/monitoring.tf](../../../infra/monitoring.tf)、[charts/clickhouse/templates/podmonitoring.yaml](../../../charts/clickhouse/templates/podmonitoring.yaml) |

### 2.3 部署拓扑图

```mermaid
flowchart TB
    subgraph VPC["VPC lakehouse-dev-vpc（区域 asia-east1）"]
        subgraph SN["子网 lakehouse-dev-subnet 10.10.0.0/20<br/>private_ip_google_access=true"]
            subgraph GKEC["GKE 集群 lakehouse（zonal: asia-east1-a）<br/>Dataplane V2 / Workload Identity / 私有节点 / 托管 Prometheus"]
                subgraph POOL1["clickhouse 节点池（n2-standard-4, 非 Spot, 污点 workload=clickhouse）"]
                    CH0["clickhouse-server-0<br/>shard 0 replica 0<br/>PVC premium-rwo 500Gi"]
                    CH1["clickhouse-server-1<br/>shard 0 replica 1<br/>PVC premium-rwo 500Gi"]
                    CH2["clickhouse-server-2<br/>shard 1 replica 0<br/>PVC premium-rwo 500Gi"]
                    CH3["clickhouse-server-3<br/>shard 1 replica 1<br/>PVC premium-rwo 500Gi"]
                    KP["clickhouse-keeper-0/1/2<br/>3 副本仲裁, PVC 20Gi"]
                end
                subgraph POOL2["general 节点池（e2-standard-2, Spot, 自动扩缩 1–3）"]
                    SVC["ClickHouse Service clickhouse<br/>GKE Internal LoadBalancer :8123 / :9000<br/>NetworkPolicy 仅放行 10.0.0.0/8"]
                    PRODAPP["orders-producer Pod × 2<br/>KSA orders-producer → GSA（Workload Identity）"]
                end
            end
        end
        ROUTER["Cloud Router + Cloud NAT<br/>出公网（拉镜像 / pip 安装依赖）"]
    end

    subgraph DFW["Dataflow worker VMs（同 VPC 同子网, 临时创建）"]
        W1["worker 1..4<br/>n1-standard-2 / n2-standard-4<br/>SA lakehouse-streaming"]
    end

    subgraph DATAPROC["Dataproc Serverless（区域 asia-east1）"]
        DPR["PySpark batch 运行时<br/>SA lakehouse-batch"]
    end

    subgraph MANAGED["Google 托管服务"]
        GCSB["GCS 桶<br/>Uniform access / PAP / 版本化"]
        PSB["Pub/Sub"]
        SMB["Secret Manager"]
        AR["Artifact Registry<br/>asia-east1-docker.pkg.dev/PROJECT_ID/lakehouse"]
        BL["BigLake Metastore<br/>REST Catalog"]
        SCHED["Cloud Scheduler → Cloud Workflows"]
        MONB["Cloud Monitoring / Logging"]
    end

    W1 -->|"HTTP 8123 → ILB 10.x（同 VPC）"| SVC
    SVC --> CH0
    SVC --> CH1
    SVC --> CH2
    SVC --> CH3
    CH0 <-->|"9009 interserver 复制"| CH1
    CH2 <-->|"9009 interserver 复制"| CH3
    CH0 --> KP
    CH1 --> KP
    CH2 --> KP
    CH3 --> KP
    W1 -->|"拉取订阅 / 写 bronze / 读 Password Secret"| PSB
    W1 --> GCSB
    W1 --> SMB
    PRODAPP -->|"publish 到 topic, 无静态密钥"| PSB
    PRODAPP -->|"拉镜像"| AR
    DPR -->|"读写 Iceberg 文件"| GCSB
    DPR --> BL
    DPR -->|"读 PySpark 代码"| GCSB
    SVC -->|"9363 /metrics（PodMonitoring 抓取）"| MONB
    CH0 --> MONB
    SCHED --> DPR
```

拓扑要点（对应 [infra/network.tf](../../../infra/network.tf)、[infra/gke.tf](../../../infra/gke.tf)、[charts/clickhouse/templates/server.yaml](../../../charts/clickhouse/templates/server.yaml)）：

- **网络**：GKE 节点私有（无公网 IP），Pod 第二网段 `10.20.0.0/16`，Service 第二网段 `10.21.0.0/20`，节点子网 `10.10.0.0/20`；Dataflow worker 用 `--network=lakehouse-<env>-vpc`、`--subnetwork=.../lakehouse-<env>-subnet` 启动在同一 VPC 内，才能访问 GKE Internal LoadBalancer 的 ClickHouse。
- **Pod 序号与 shard/replica 映射**：Chart 用 `ORDINAL / replicas` 计算 `CH_SHARD`、`ORDINAL % replicas` 计算 `CH_REPLICA`；生产 2 shard × 2 replica 时 `server-0/1` 属 shard 0（replica 0/1），`server-2/3` 属 shard 1（replica 0/1）。`remote_servers` 集群名为 `lakehouse`，即 DDL 里 `ON CLUSTER lakehouse` 的目标。
- **NetworkPolicy**：只放行同实例 ClickHouse 组件（8123/9000/9009/9010）与 `10.0.0.0/8`（8123/9000/9009）；生产 overlay 另加 `loadBalancerSourceRanges: [10.0.0.0/8]`，保证 ILB 只接受 VPC 内来源。
- **节点池隔离**：ClickHouse 独占 `clickhouse` 节点池（非 Spot，污点 `workload=clickhouse:NoSchedule`，`max_surge=1, max_unavailable=0`），避免与无状态负载争抢资源；Producer 这类无状态负载放 `general` 节点池（可 Spot）。
- **出网**：私有节点通过 Cloud NAT 访问 Artifact Registry 以外的公网（例如 Dataflow worker `pip install` 依赖）。
- **权限面**：`lakehouse-streaming` 只能读流式订阅、写 lake 桶、读写入密码 Secret；`lakehouse-batch` 有 `biglake.editor` + 桶 `objectAdmin`；`orders-producer`（手工创建，见 §8）只有 `roles/pubsub.publisher`。

### 2.4 关键数据边界与所有权

| 数据域 | 位置 | 保留期 | 谁写 | 谁读 | If 丢失怎么办 |
| --- | --- | --- | --- | --- | --- |
| 事件流（缓冲） | Pub/Sub 订阅 | 7 天（`604800s`） | Producer / 业务系统 | Dataflow、DLQ 排障 | 订阅保留期内可从 publish 端重放；超过则丢 |
| 原始事实（bronze） | `gs://<bucket>/bronze/events/` | 随桶生命周期降冷，不主动删 | Dataflow | `bronze_to_iceberg.py`、回灌脚本 | 开启版本化可找回旧版本；是 ClickHouse 回灌的唯一来源 |
| 死信样本 | `gs://<bucket>/deadletter/events/` | 随桶生命周期 | Dataflow `ParseFn` | 人工排障、回放 | 可从上游重发 |
| 服务层热数据 | ClickHouse PVC | `events` 90 天 TTL；`orders`/`order_paid` 无 TTL（扩展项） | Dataflow（经 `events` + MV） | 看板 / BI（`reader`） | 从 bronze 重放或副本同步 |
| 湖表事实（silver） | Iceberg `lakehouse.silver.events` + `gs://<bucket>/lakehouse/` | 长期（快照保留 7 天 / 5 个） | 每日批处理 | gold 作业、临时分析 | 快照时间旅行；或调大 `--lookback-hours` 从 bronze 重算 |
| 湖表指标（gold） | Iceberg `lakehouse.gold.daily_order_metrics` | 长期 | gold 作业 | 财务 / 运营 / BI | 重跑 `make gold-run GOLD_DATE=...` |
| 元数据 | BigLake Metastore | 托管 | Spark 作业 / `make bootstrap` | Spark 作业 | 托管，无本地状态 |
| 密钥 | Secret Manager + K8s Secret `clickhouse-credentials` | 版本化 | `make bootstrap` / 轮换流程 | ClickHouse Pod、Dataflow、`verify_e2e.sh` | 重新生成版本并 `make secrets` |

---

## 3. 数据契约与事件状态机

### 3.1 事件 JSON 契约

Producer 发布的消息体与平台通用事件契约完全一致（见根 [README.md](../../../README.md) 的“数据契约”），为 UTF-8 JSON 对象：

```json
{
  "event_id": "ord-20261220010101-00000001:order_paid:2",
  "event_type": "order_paid",
  "ts": 1797728461234,
  "source": "orders-producer",
  "payload": {
    "order_id": "ord-20261220010101-00000001",
    "user_id": "usr-042317",
    "status": "paid",
    "amount_cents": 13450,
    "currency": "USD",
    "country": "DE",
    "channel": "app",
    "created_at_ms": 1797728460123,
    "version": 2
  }
}
```

消息由 Producer 的 `plan_order()` 生成，外层字段与内层 payload 的字段含义如下：

| 字段 | 类型 | 必填 | 约束（`transforms.py`） | 说明 |
| --- | --- | --- | --- | --- |
| `event_id` | string / int | 是 | 去空白后非空，≤ 256 字符 | 全局唯一事件标识；订单实例命名 `{order_id}:{event_type}:{version}` |
| `event_type` | string | 是 | 非空，≤ 128 字符 | 订单生命周期取值见 §3.2 |
| `ts` | epoch 秒 / epoch 毫秒 / ISO-8601 | 是 | 可解析为 UTC 时间 | 事件发生时间（event time）；订单实例用 epoch 毫秒。归一化为 `DateTime64(3, 'UTC')` |
| `source` | string | 否 | ≤ 64 字符，缺省 `unknown` | 订单实例固定 `orders-producer` |
| `payload` | 任意 JSON | 否 | 序列化后 ≤ 1,000,000 字节 | 对象按 `sort_keys=True` 紧凑序列化为字符串（`payload` 为字符串时原样保留），保证重放时内容确定、可去重 |
| `payload.order_id` | string | 业务必填 | — | 订单主键，实例格式 `ord-<run_id>-<8 位序号>`；同时是 Pub/Sub ordering key |
| `payload.user_id` | string | 业务必填 | — | 买家标识（伪匿名，`usr-000001`–`usr-199999`），见 §12.3 |
| `payload.status` | string | 业务必填 | — | 状态机状态：`created` / `paid` / `delivered` / `refunded` / `cancelled` |
| `payload.amount_cents` | int | 业务必填 | 500 ≤ x ≤ 2,000,000（$5–$20,000） | 订单金额（分），ULID 之外不用浮点 |
| `payload.currency` | string | 业务必填 | 实例固定 `USD` | 币种；多币种演进见 §13.1 |
| `payload.country` | string | 业务必填 | US/DE/GB/JP/SG | 下单国家 |
| `payload.channel` | string | 业务必填 | web/app/marketplace | 下单渠道 |
| `payload.created_at_ms` | int | 业务必填 | epoch 毫秒 | 下单时间；同一订单的所有事件保持一致（用于 ClickHouse 分区 `toYYYYMM(created_at)`） |
| `payload.version` | int | 业务必填 | 1, 2, 3, 4 递增 | 状态版本；`order_created`=1，`order_paid`/`order_cancelled`=2，`shipment_delivered`=3，`order_refunded`=4 |

> `event_id` 的命名规则是理解整套幂等设计的关键：`order_created`/`order_paid`/`shipment_delivered`/`order_cancelled`/`order_refunded` 在单个订单内各出现一次，因此 `{order_id}:{event_type}:{version}` 天然唯一；同一订单的多个事件不同 `event_id`，同一事件的重放则 `event_id` 相同——这使 `ReplacingMergeTree`（在 `events_local` 按 `(event_type, ts, event_id)` 排序）与批处理 `dropDuplicates(["event_id"])` 都能识别“重复投递”。

### 3.2 订单生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> Created: order_created, version=1, status=created
    Created --> Paid: order_paid, version=2, status=paid, 98%
    Created --> Cancelled: order_cancelled, version=2, status=cancelled, 2%
    Paid --> Delivered: shipment_delivered, version=3, status=delivered
    Delivered --> Refunded: order_refunded, version=4, status=refunded, 5%
    Delivered --> [*]: 签收完成且无退款
    Refunded --> [*]
    Cancelled --> [*]
    Paid --> Paid: 重复投递, 同 event_id 或同版本
    note right of Created
        event_time 偏移:
        created  : +0 ms
        paid     : +100..800 ms
        cancelled: +200..1200 ms
        delivered: +600..2000 ms
        refunded : delivered + 200..1000 ms
    end note
```

状态与版本的对应关系（与 `order_event_producer.py::plan_order` 及测试 `tests/test_order_producer.py` 一致）：

| 状态 `status` | 事件 `event_type` | `version` | 终态？ | 说明 |
| --- | --- | --- | --- | --- |
| `created` | `order_created` | 1 | 否 | 下单即产生；`ts` 等于 `created_at_ms` |
| `paid` | `order_paid` | 2 | 否 | 进入支付事实表 `order_paid` |
| `cancelled` | `order_cancelled` | 2 | 是 | 取消路径到此结束，不再有支付/发货事件 |
| `delivered` | `shipment_delivered` | 3 | 是（订单完成） | 无退款时的最终状态 |
| `refunded` | `order_refunded` | 4 | 是 | 签收后退款（`refund_rate` 默认 5%） |

状态机的三条不变量（被 `tests/test_order_producer.py` 断言保护）：

1. 同一订单 `version` 严格递增、不重复；`ts` 随 `version` 单调不减。
2. `payload.created_at_ms` 在同一订单的所有事件中恒等，`currency` 恒为 `USD`，`amount_cents` 恒定（退款不改变订单金额，退款金额即支付金额，是简化建模）。
3. 取消订单只有 2 个事件；退款订单有 4 个事件；正常订单有 3 个事件。

### 3.3 乱序、重复、迟到：各层如何处理

Producer 按 `order_id` 设置 `ordering_key` 并启用客户端消息排序（`enable_message_ordering=True`），同一订单的事件在发布端有序；但订阅 `lakehouse-<env>-events-stream` **没有开启** `enable_message_ordering`（[infra/pubsub.tf](../../../infra/pubsub.tf)），且 Dataflow 的 `GroupIntoBatches` 按 `crc32(event_id) % 64` 分桶、`lakehouse.events` 按 `rand()` 分片，因此下游必须假设**乱序 + 重复 + 迟到**都是常态。设计上，正确性不依赖顺序，而依赖“版本号取最大 + 幂等键”。

| 异常场景 | 可能原因 | ClickHouse 实时层处理 | 离线层处理 |
| --- | --- | --- | --- |
| 重复投递（同 `event_id` 多次到达） | Dataflow at-least-once、批重试、DLQ 回放 | `events_local` 的 `ReplacingMergeTree` 排序键含 `event_id`、版本列 `ingested_at`；`orders_local` 按 `order_id` 去重、版本列 `updated_at = ts`（同版本只留一份）；`order_paid_local` 按 `event_id` 去重、版本列 `ingested_at`。查询用 `FINAL` | silver 按 `event_id` `MERGE`（`source.ts >= target.ts` 才更新）；gold 先 `dropDuplicates(["event_id"])` 再聚合 |
| 乱序（`order_paid` 先于 `order_created` 到达，或状态回退） | 订阅未启用有序投递、分桶/分片打散、重试延迟 | `orders_local` 以 `updated_at`（事件时间 `ts`）为版本列：`ReplacingMergeTree` 合并与 `FINAL` 总是保留 `ts` 最大的行，所以 `created`(v1, ts0) 不会覆盖 `paid`(v2, ts0+δ)；**前提是事件时间单调**（由 Producer 的 `offset_ms ≥ 0` 与 `version` 递增保证） | `bronze_to_iceberg.py` 的 `MERGE` 条件 `source.ts >= target.ts` 防止旧数据覆盖新数据；`dedupe_batch` 保留 `ts` 最新 |
| 迟到（事件时间落后，或延迟数据晚于窗口） | 上游补发、下游恢复后重放、时钟偏差 | 窗口只影响 bronze 文件归属与写入时机，不影响行内容；`orders`/`order_paid` 的确定由时间戳与版本决定，晚到也会被正确吸收（仪表板可见延迟） | 每日批处理 `lookback-hours=24`：只扫描最近 24 小时**修改**的 bronze 文件，覆盖迟到与重放；超过 24 小时的数据可调大参数或重跑 |
| 非法消息（坏 JSON / 缺必填 / 超长） | 上游 bug、灰度发布错误 | 不进入 ClickHouse | `ParseFn` 侧输出到 `gs://<bucket>/deadletter/events/`，Dataflow ack 该消息；不阻塞主链路（详见 §3.4） |
| 金额/字段缺失的“合法 JSON” | 上游未按契约填 payload | MV 的 `JSONExtract*` 返回默认值（空串 / 0），可能写出 `order_id = ''` 或 `amount_cents = 0` 的脏行 | gold 侧 `F.filter(F.col("p.order_id").isNotNull())` 过滤；建议在 `ParseFn` 增加订单业务校验（扩展项，见 §9.6） |

```mermaid
sequenceDiagram
    autonumber
    participant OMS as 订单/支付服务
    participant PS as Pub/Sub 订阅
    participant DF as Dataflow ParseFn
    participant CH as ClickHouse events_local
    participant MV as 物化视图
    participant ORD as orders_local
    participant PAID as order_paid_local

    Note over OMS,PAID: 场景：order_paid 先到，order_created 后到（乱序）
    OMS->>PS: 发布 order_paid (ts=T+300ms, version=2)
    PS->>DF: 投递
    DF->>CH: 写入行 (event_id=...:order_paid:2, ts=T+300ms)
    CH->>MV: 触发 mv_events_to_orders / mv_events_to_order_paid
    MV->>ORD: 插入 status=paid, version=2, updated_at=T+300ms
    MV->>PAID: 插入 event_id=...:order_paid:2, paid_at=T+300ms
    OMS->>PS: 发布 order_created (ts=T, version=1)（晚到）
    PS->>DF: 投递
    DF->>CH: 写入行 (event_id=...:order_created:1, ts=T)
    CH->>MV: 触发
    MV->>ORD: 插入 status=created, version=1, updated_at=T
    Note over ORD: 查询 orders FINAL 时按 order_id 合并，<br/>版本 updated_at 取最大 → 保留 paid，不倒退
    OPT order_created 重复投递一次
        OMS->>PS: 重放同 event_id
        PS->>DF: 投递
        DF->>CH: 写入重复行
        Note over CH: events_local 按 event_id 去重；<br/>orders_local 同版本去重（ReplacingMergeTree 最终一致）
    END
```

### 3.4 两层死信的语义差异

理解这一点能避免排障时找错位置：

| 类型 | 触发条件 | 落点 | 谁 ack 了消息 | 排障入口 | 告警 |
| --- | --- | --- | --- | --- | --- |
| 应用死信（GCS deadletter） | `ParseFn` 抛出 `ParseError`（非 UTF-8 / 非 JSON / 非对象 / 缺 `event_id`、`event_type`、`ts` / 字段超长 / `ts` 不可解析） | `gs://<bucket>/deadletter/events/dead-letter-*.jsonl`（每行 `{"error": "...", "raw": "截断到 2000 字符"}`） | Dataflow 已 ack（消息不重试） | `gcloud storage ls/cat` | 现有告警未覆盖（扩展项：按文件数或日志 ERROR 计数告警） |
| 传输死信（Pub/Sub DLQ） | 消息**未成功 ack** 且投递次数达到 `max_delivery_attempts = 5`（例如 `ClickHouseWriter` 持续抛异常、worker 异常、非 `ParseError` 异常、处理超 ack deadline 60 s） | topic `lakehouse-<env>-events-dlq` → 订阅 `lakehouse-<env>-events-dlq-sub`（保留 7 天） | 由 Pub/Sub 转入 DLQ，主订阅不再投递 | `gcloud pubsub subscriptions pull ... --limit=20`；GCS 死信文件抽样 | `infra/monitoring.tf`：DLQ 订阅 `num_undelivered_messages > 0` 立即告警 |

```mermaid
flowchart LR
    A["Pub/Sub 消息"] --> B{"ParseFn"}
    B -->|"ParseError"| C["GCS deadletter<br/>dead-letter-*.jsonl"]
    B -->|"成功"| D["bronze + ClickHouse 分支"]
    D -->|"写入成功 / ack"| E["完成"]
    D -->|"ClickHouseWriter 异常<br/>或超 ack deadline"| F["不 ack，重试退避<br/>1s → 60s"]
    F -->|"投递次数 < 5"| A
    F -->|"投递次数 = 5"| G["Pub/Sub DLQ topic"]
    G --> H["DLQ 订阅<br/>保留 7 天 + 告警"]
    H -->|"人工确认后回放"| A
```

### 3.5 at-least-once 责任矩阵

| 层 | 投递/写入语义 | 幂等机制 | 去重键 / 版本 | 查询侧是否需要补偿 |
| --- | --- | --- | --- | --- |
| Producer → Pub/Sub | 发布重试可能产生重复（客户端自动重试） | 无（允许重复） | `event_id` 唯一 | — |
| Pub/Sub → Dataflow | at-least-once（ack 前失败会重投） | 无 | — | — |
| Dataflow → GCS bronze | 文件以窗口为界、失败重试可能产生重叠文件 | 无（允许重复文件） | 批处理读取时按 `event_id` 批内去重 | 否（silver MERGE 去重） |
| Dataflow → ClickHouse `events` | 批量插入重试可能重复插入 | `ReplicatedReplacingMergeTree`（ORDER BY 含 `event_id`，版本 `ingested_at`） | `(event_type, ts, event_id)` | 是：精确查询用 `FINAL` |
| MV → `orders_local` | 与源事件一一对应插入（每个订单事件一次） | `ReplacingMergeTree`（ORDER BY `order_id`，版本 `updated_at = ts`） | `order_id`，版本取 `ts` 最大 | 是：精确查询用 `FINAL` |
| MV → `order_paid_local` | 每个 `order_paid` 事件一次 | `ReplacingMergeTree`（ORDER BY `event_id`，版本 `ingested_at`） | `event_id` | 是：精确查询用 `FINAL` |
| bronze → Iceberg silver | 批作业至少一次（MERGE 重跑） | `MERGE INTO ... ON target.event_id = source.event_id` + `source.ts >= target.ts` | `event_id` | 否 |
| silver → gold | 按天重跑 | `MERGE INTO ... ON metric_date, country, channel` + `UPDATE SET *` | `(metric_date, country, channel)` | 否 |

---

## 4. ClickHouse 实时服务层

### 4.1 DDL 逐段走读（`examples/orders-realtime/sql/001_orders_schema.sql`）

执行方式（`make e2e-schema`，见 [Makefile](../../../Makefile)）：

```make
e2e-schema: kubeconfig ## 创建订单实时表与物化视图（orders / order_paid）
	@PW="$$(gcloud secrets versions access latest --secret $(CLICKHOUSE_SECRET) --project $(PROJECT_ID))"; \
	kubectl -n $(NAMESPACE) exec -i $(RELEASE)-server-0 -- clickhouse-client \
		--user lakehouse --password "$$PW" --multiquery < examples/orders-realtime/sql/001_orders_schema.sql
```

脚本内所有对象都带 `ON CLUSTER lakehouse`，由 ClickHouse 分布式 DDL（`/clickhouse/task_queue/ddl`）下发到每个 shard / replica；`Replicated*` 引擎的 Keeper 路径用宏 `{shard}` / `{replica}` 区分每副本。

#### 4.1.1 订单最新状态表 `orders_local` / `orders`

```sql
CREATE TABLE IF NOT EXISTS lakehouse.orders_local ON CLUSTER lakehouse
(
    order_id      String,
    user_id       String,
    status        LowCardinality(String),
    amount_cents  UInt64,
    currency      LowCardinality(String),
    country       LowCardinality(String),
    channel       LowCardinality(String),
    version       UInt32,
    created_at    DateTime64(3, 'UTC'),
    updated_at    DateTime64(3, 'UTC'),
    ingested_at   DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/lakehouse/orders_local',
    '{replica}',
    updated_at
)
PARTITION BY toYYYYMM(created_at)
ORDER BY (order_id)
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS lakehouse.orders ON CLUSTER lakehouse
AS lakehouse.orders_local
ENGINE = Distributed(lakehouse, lakehouse, orders_local, rand());
```

设计决策逐条解释：

| 设计点 | 选择 | 为什么 |
| --- | --- | --- |
| 引擎 | `ReplicatedReplacingMergeTree` | 同一 `order_id` 的多个版本（created → paid → delivered → refunded/cancelled）在后台合并时只保留版本列最大的一行，天然实现“upsert + 去重”；复制由 Keeper 协调 |
| 版本列 | `updated_at`（值为源事件的 `ts`） | 用**事件时间**而非处理时间作为版本：乱序到达时，`paid`（ts 晚于 `created`）始终胜出，不会因为 `created` 晚到而把状态回退成旧值 |
| 分区键 | `PARTITION BY toYYYYMM(created_at)` | 按订单创建月分区：订单的所有生命周期事件永远落在同一分区（`created_at_ms` 在整单内恒定），合并不跨分区；月度分区便于 TTL、分区裁剪与整月归档；同时避免按 `updated_at` 分区导致的“跨月更新造成跨分区重复” |
| 排序键 | `ORDER BY (order_id)` | 去重键即 `order_id`：`ReplacingMergeTree` 只在同一分区内以排序键判重，故排序键必须是“每订单一行”的粒度；`order_id` 同时是主键，按单查状态最快。没有把 `created_at` 纳入排序键是因为同一订单只有一行且分区已按创建月隔离 |
| 列类型 | 维度列 `LowCardinality(String)`；金额 `UInt64`；时间 `DateTime64(3, 'UTC')` | 低基数字典编码省空间；金额用整数分避免浮点误差；毫秒精度 + 显式 UTC 避免时区歧义 |
| `version` 列 | 保留 `payload.version`（UInt32） | 便于排查“哪一版事件胜出”，也是跨层对账的辅助字段；它**不**作为 `ReplacingMergeTree` 版本列（事件时间对所有路径都单调） |
| `ingested_at` | `DEFAULT now64(3)` | 写入时间，用于排查写入延迟（不参与去重） |
| 入口 | `Distributed(lakehouse, lakehouse, orders_local, rand())` | 统一查询入口（跨 shard 合并）；`rand()` 只是给直接写 Distributed 表留的默认分片策略，MV 实际写本地表（见 §4.4） |

#### 4.1.2 支付事实表 `order_paid_local` / `order_paid`

```sql
CREATE TABLE IF NOT EXISTS lakehouse.order_paid_local ON CLUSTER lakehouse
(
    event_id     String,
    order_id     String,
    user_id      String,
    amount_cents UInt64,
    currency     LowCardinality(String),
    country      LowCardinality(String),
    channel      LowCardinality(String),
    paid_at      DateTime64(3, 'UTC'),
    ingested_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/lakehouse/order_paid_local',
    '{replica}',
    ingested_at
)
PARTITION BY toYYYYMM(paid_at)
ORDER BY (event_id)
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS lakehouse.order_paid ON CLUSTER lakehouse
AS lakehouse.order_paid_local
ENGINE = Distributed(lakehouse, lakehouse, order_paid_local, rand());
```

为什么支付事实表与订单状态表分开建模：

| 设计点 | 选择 | 为什么 |
| --- | --- | --- |
| 为什么单独一张表 | 事实表只追加 `order_paid` 事件 | 支付是财务事实：需要按 `paid_at` 时间窗口统计 GMV、按国家/渠道聚合、与 gold 对账；放在状态表里会因状态演进丢失“支付发生时刻”（`order_paid` 只有一次，且后续状态会覆盖它） |
| 去重键 | `ORDER BY (event_id)`，版本列 `ingested_at` | 一个支付事件对外就是一个 `event_id`，重放同 `event_id` 时内容相同，按写入时间取最后一条即可；与 `orders` 按 `order_id` 去重形成互补（状态看单、事实看事件） |
| 分区键 | `toYYYYMM(paid_at)` | GMV 查询天然按 `paid_at` 时间窗口过滤，月度分区可裁剪；支付事实一经写入不随生命周期变化 |
| `ingested_at` 作版本列 | 而非 `paid_at` | 同一 `event_id` 的重复行 `paid_at` 相同，用写入时间作版本使“最后一次写入胜出”，语义与去重目标一致（`paid_at` 同值也无所谓） |

#### 4.1.3 物化视图 `mv_events_to_orders` / `mv_events_to_order_paid`

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS lakehouse.mv_events_to_orders ON CLUSTER lakehouse
TO lakehouse.orders_local
AS
SELECT
    JSONExtractString(payload, 'order_id') AS order_id,
    JSONExtractString(payload, 'user_id') AS user_id,
    JSONExtractString(payload, 'status') AS status,
    JSONExtractUInt(payload, 'amount_cents') AS amount_cents,
    JSONExtractString(payload, 'currency') AS currency,
    JSONExtractString(payload, 'country') AS country,
    JSONExtractString(payload, 'channel') AS channel,
    toUInt32(JSONExtractUInt(payload, 'version')) AS version,
    fromUnixTimestamp64Milli(JSONExtractInt(payload, 'created_at_ms'), 'UTC') AS created_at,
    ts AS updated_at
FROM lakehouse.events_local
WHERE event_type IN (
    'order_created', 'order_paid', 'shipment_delivered', 'order_cancelled', 'order_refunded'
);

CREATE MATERIALIZED VIEW IF NOT EXISTS lakehouse.mv_events_to_order_paid ON CLUSTER lakehouse
TO lakehouse.order_paid_local
AS
SELECT
    event_id, JSONExtractString(payload, 'order_id') AS order_id,
    JSONExtractString(payload, 'user_id') AS user_id,
    JSONExtractUInt(payload, 'amount_cents') AS amount_cents,
    JSONExtractString(payload, 'currency') AS currency,
    JSONExtractString(payload, 'country') AS country,
    JSONExtractString(payload, 'channel') AS channel,
    ts AS paid_at
FROM lakehouse.events_local
WHERE event_type = 'order_paid';
```

MV 机制要点：

1. **`TO 本地表`（显式目标表）**：两个 MV 分别 `TO lakehouse.orders_local` 与 `TO lakehouse.order_paid_local`。ClickHouse 的 MV 只是一个 INSERT 触发器：源表（`events_local`）有新数据块写入时，对满足 `WHERE` 的行执行 `SELECT` 并把结果插入目标本地表。**不存自己的数据**，所以目标表的引擎、排序键、分区键才决定去重与存储布局。
2. **读 `events_local` 而不是 `events`**：MV 挂在每个 shard 的本地表 `events_local` 上，Dataflow 通过 Distributed 表 `lakehouse.events` 写入时，Distributed 把块转发到某个 shard 的 `events_local`，插入在该 shard 上触发 MV，目标 `orders_local` / `order_paid_local` 也是本地表——**源与目标的写入在同一 shard 内完成，没有跨分片写放大**。若 MV 读 Distributed 表，则每次插入会先扇出到所有 shard 再各自触发，既重复又昂贵（典型的 ClickHouse 反模式）。
3. **`JSONExtract*` 函数族**：`payload` 在平台契约里是紧凑 JSON 字符串（`String` 列），物化时直接从字符串解析——`JSONExtractString / JSONExtractUInt / JSONExtractInt` 按路径取值；路径不存在时返回默认值（空串或 0），不会报错。这带来“容错但可能产出空值脏行”的特性（§3.3 表与 §4.7 反模式）。
4. **`fromUnixTimestamp64Milli(..., 'UTC')`**：`created_at_ms` 是 epoch 毫秒整数，需要转成 `DateTime64(3, 'UTC')` 才能与 `created_at` 列类型匹配并保持 UTC 时区语义。
5. **`ts AS updated_at`**：源表 `events_local.ts` 本身就是 `DateTime64(3, 'UTC')`（`transforms.py` 把 `ts` 归一化为 UTC datetime 后写入），直接作为状态版本列。
6. **仅过滤订单类事件**：两个 MV 分别用 `WHERE event_type IN (...)` 与 `WHERE event_type = 'order_paid'` 过滤，泛化事件（`page_view`、`smoke` 等）不会污染订单表。`events_local` 上的查询条件是分区裁剪的一部分：`event_type` 是排序键第一列，过滤高效。
7. **复制与重复的兜底**：`events_local` 自身是复制表；在接收插入的副本上触发 MV，目标复制表再由 Keeper 复制到同 shard 的对端副本。极端情况下（对端副本因复制拉取/恢复导致 MV 重放），重复行会由目标表的 `ReplacingMergeTree` 吸收；但**不要**据此认为可以随意重放——重复会放大 parts 与写入量，精确性仍依赖 `FINAL`。

```mermaid
erDiagram
    EVENTS_LOCAL ||--o{ ORDERS_LOCAL : "mv_events_to_orders (同 shard 内)"
    EVENTS_LOCAL ||--o{ ORDER_PAID_LOCAL : "mv_events_to_order_paid (仅 order_paid)"
    EVENTS_LOCAL {
        String event_id PK "排序键第3列, <=256字符"
        String event_type "排序键第1列, LowCardinality"
        DateTime64 ts "排序键第2列, UTC, 事件时间"
        String source "订单实例固定 orders-producer"
        String payload "紧凑 JSON 字符串"
        DateTime64 ingested_at "版本列, DEFAULT now64(3)"
    }
    ORDERS_LOCAL {
        String order_id PK "排序键, 每单一行"
        String user_id "伪匿名买家ID"
        String status "created/paid/delivered/refunded/cancelled"
        UInt64 amount_cents "订单金额(分)"
        String currency "USD"
        String country "US/DE/GB/JP/SG"
        String channel "web/app/marketplace"
        UInt32 version "事件版本 1..4"
        DateTime64 created_at "分区键 toYYYYMM(created_at)"
        DateTime64 updated_at "版本列 = 事件 ts"
    }
    ORDER_PAID_LOCAL {
        String event_id PK "排序键, 支付事件ID"
        String order_id "订单ID"
        String user_id "买家ID"
        UInt64 amount_cents "支付金额(分)"
        String currency "USD"
        String country "国家"
        String channel "渠道"
        DateTime64 paid_at "分区键 toYYYYMM(paid_at) = 事件ts"
        DateTime64 ingested_at "版本列"
    }
```

### 4.2 `FINAL` 的语义、代价与使用原则

`ReplacingMergeTree` 的去重是**后台异步合并时**发生的：在合并完成前，同一个 `order_id` 的多个版本、同一个 `event_id` 的多份重复行都会同时存在。`FINAL` 强制在查询时对每个分区、每个 shard 做“按排序键保留版本最大行”的合并，保证结果精确。

```mermaid
flowchart LR
    subgraph BEFORE["合并前（同一分区、同一 shard）"]
        A1["order_id=ord-1<br/>status=created, updated_at=T, v=1"]
        A2["order_id=ord-1<br/>status=paid, updated_at=T+300ms, v=2"]
        A3["order_id=ord-1<br/>status=paid, updated_at=T+300ms, v=2 (重复)"]
        B1["order_id=ord-2<br/>status=delivered, updated_at=T+800ms, v=3"]
    end
    subgraph AFTER["ReplacingMergeTree 合并 / FINAL"]
        C1["order_id=ord-1<br/>status=paid, updated_at=T+300ms, v=2"]
        C2["order_id=ord-2<br/>status=delivered, updated_at=T+800ms, v=3"]
    end
    BEFORE -->|"按 order_id 分组, 取版本列 updated_at 最大"| AFTER
```

| 方面 | 说明 |
| --- | --- |
| 语义 | 对每个排序键（`orders_local`: `order_id`；`order_paid_local`: `event_id`；`events_local`: `(event_type, ts, event_id)`）保留版本列最大的一行；版本列相同的重复行只保留其一 |
| 代价 | 查询时需要读取该分区/该 granule 内被“遮蔽”的旧行，内存与 CPU 开销与历史版本数成正比；`FINAL` 在较新版本中已做算法优化（按主键查找而非全量排序），但对大范围扫描仍显著慢于非 FINAL |
| 有效范围 | **只在单个 shard 的本地表内生效**；对 Distributed 表使用 `FINAL` 时下推到各 shard 本地执行合并，但**不会跨 shard 去重**（见 §4.6） |
| 使用原则 | 精确口径（金额、订单数、终态计数、对账、校验脚本）必须用 `FINAL`；趋势类/探索类查询可为性能省略；不要用 `OPTIMIZE ... FINAL` 在线上替代查询时 `FINAL` |
| 替代写法 | 不要依赖 `FINAL` 时，可用聚合改写：按业务键 `GROUP BY` + `argMax(col, version_col)` 或 `sum(amount_cents)` 配合 `uniqExact(order_id)`，代价是每个字段都要显式聚合，可读性差，适合超大规模精确报表 |
| 分区裁剪 | `WHERE created_at >= ...`、`WHERE paid_at >= ...`、`WHERE ts >= ...` 能跳过无关分区；查询务必带时间条件（防止全表扫描与 TTL 边界外的历史分区） |

### 4.3 Distributed 表与跨 shard 边界（专家注意点）

`Distributed(lakehouse, lakehouse, orders_local, rand())` 的查询行为是“扇出到所有 shard 的本地表，汇总结果”。这带来一个必须知晓的边界：

- 源事件 `events_local` 的分片由 `lakehouse.events` 的 `rand()` 在所有 shard 间随机分发（Dataflow 攒批按 `crc32(event_id) % 64` 分桶，只是确定性地把某个 `event_id` 路由到固定桶，不保证同一订单的多个事件落同一 shard）。
- 物化视图保证“**写入路径同 shard**”（事件与它的 MV 派生行在同一 shard）；但在 **shard 数 > 1** 时，同一个 `order_id` 的 `created` 事件和 `paid` 事件可能落在不同 shard，各自在自己的 shard 的 `orders_local` 里形成一行；`FINAL` 仅在 shard 内合并，因此 `orders FINAL` 可能出现同一 `order_id` 的两行（`created` 与 `paid`）。
- 后果：`orders` 上用 `count()`、`countIf(status=...)` 的统计可能多算；`uniqExact(order_id)` 不受影响（同一订单被计数一次）；`order_paid` 因为按 `event_id` 去重（同一事件不分 shard 复制），不受此问题影响（每个支付事件只在一处写入一次）。
- 缓解手段（按代价从低到高）：
  1. 查询用 `uniqExact(order_id)` 或按 `order_id` 聚合后再 `argMax(status, updated_at)`（跨 shard 归并）；
  2. 让同订单事件同 shard：`events` 的 Distributed 分片键改为基于 `order_id` 的哈希（如 `xxHash64(JSONExtractString(payload, 'order_id'))`），并把 Dataflow 分桶键改为 `order_id`/`order_event` 复合键；需要改 DDL 与 `ingest.py` 参数；
  3. dev 单 shard（`shards: 1`）没有该问题；上线生产 2 shard 前需评估或补齐。
- 本实例的 `verify_e2e.sh` 使用 `uniqExact(order_id)` 统计订单总量，但 `--wait` 的终态计数使用 `countIf(status IN ('delivered','refunded','cancelled')) FROM lakehouse.orders FINAL`——在 2 shard 且发生分裂时可能高估终态数。生产多 shard 环境建议把"终态订单数"改为 `uniqExactIf(order_id, status IN (...))` 或按上述 1 的方式改写（扩展项，见 §9.6）。

### 4.4 写入路径：从事件到三张表

```mermaid
sequenceDiagram
    autonumber
    participant DF as Dataflow ClickHouseWriter
    participant EV as lakehouse.events (Distributed)
    participant S0 as shard 0 events_local
    participant MV as mv_events_to_orders (shard 0)
    participant ORD0 as shard 0 orders_local
    participant PAID0 as shard 0 order_paid_local
    participant K as Keeper
    participant ORD1 as shard 0 orders_local (replica 1)

    DF->>EV: INSERT 5 列 (event_id, event_type, ts, source, payload)<br/>settings insert_distributed_sync=1
    EV->>S0: rand() 选 shard 0，写入对应副本
    Note over EV,DF: 同步等待所有 shard 写入完成才返回
    S0->>K: 记录 part 到复制日志
    S0->>MV: 新块触发 INSERT 触发器
    MV->>ORD0: SELECT JSONExtract... WHERE event_type IN (...)<br/>TO orders_local
    MV->>PAID0: SELECT ... WHERE event_type = 'order_paid'<br/>TO order_paid_local
    ORD0->>K: 复制 part
    PAID0->>K: 复制 part
    K->>ORD1: 对端副本拉取 part（MV 不再重复触发）
    S0-->>DF: 插入确认（立即可查）
```

为什么 `insert_distributed_sync=1`：`ClickHouseWriter` 的注释写明“等待数据写入所有 shard 后再确认，保证批次返回后立即可查”；缺少它时 Distributed 表可能先返回、数据异步转发，导致刚写完查询不到（新鲜度抖动）。代价是单批写入延迟更高，事件量极大时可改成异步（`ingest.py` 里可调整，见 §5.4）。

### 4.5 看板与数据质量查询（`examples/orders-realtime/sql/002_dashboard_queries.sql`）

所有查询面向 `reader` 只读账号。逐条说明口径与“预期结果”（以 `make e2e-produce` 默认 1000 单、`E2E_RATE=500` 为例，时间窗口内可见）：

| # | 查询 | 口径 | 预期结果（刚生产 1000 单后，Illustrative） | 注意点 |
| --- | --- | --- | --- | --- |
| 1 | 最近 5 分钟按国家实时 GMV | `lakehouse.order_paid FINAL`，`paid_at >= now64(3) - INTERVAL 5 MINUTE`，`uniqExact(order_id)`、`sum(amount_cents)/100.0` | 3–5 行（US/DE/GB/JP/SG 中的覆盖），`gmv_usd` 合计约 $100k 量级（980 单 × ~$136） | 这是**毛支付** GMV，不扣退款；`paid_at` 用事件时间，要求数据准时到达 |
| 2 | 最近 1 小时订单漏斗 | `lakehouse.orders FINAL`，`WHERE updated_at >= now64(3) - INTERVAL 1 HOUR`，`countIf(status=...)` | `created_orders` 略大于 `paid_orders`（1000 vs ~980）；`delivered_orders` 接近 `paid_orders`；`refunded_orders` ≈ 5%；`cancelled_orders` ≈ 2% | 按“最近 1 小时内**有新事件**的订单”统计最新状态，适合看实时流量漏斗，不等于全量漏斗 |
| 3 | 订单状态分布与金额（最近 24 小时创建） | `lakehouse.orders FINAL`，`WHERE created_at >= now64(3) - INTERVAL 24 HOUR`，按 `status` 分组 `count()`、`sum/avg(amount_cents)/100.0` | 5 行状态（可能缺某状态），`orders` 合计 = 24 小时内全部订单数；`avg_order_value_usd` 在 90–140 美元区间 | `count()` 依赖 FINAL 去重；单 shard 精确，多 shard 见 §4.3 |
| 4 | 实时摄入吞吐与新鲜度（最近 15 分钟按分钟） | `lakehouse.events FINAL`，`WHERE ts >= now64(3) - INTERVAL 15 MINUTE`，`toStartOfMinute(ts)`，`count()` 与 `uniqExact(event_id)` | 每分钟一行；生产 1000 单若 2 秒内发完，集中在 1–2 分钟 | `events FINAL` 是最重的查询，仅用于短窗口巡检；对比 `count()` 与 `uniqExact(event_id)` 可看重复率 |
| 5 | 渠道营收 Top 5（最近 24 小时支付成功） | `lakehouse.order_paid FINAL`，`paid_at` 24 小时，按 `country, channel` 分组 | 最多 5 行，US/web、US/app 等组合领先（US 40%、web 55%） | 可用于渠道归因 Top-N 看板；不要用 `events` 维度表 JOIN（ClickHouse 不适合高频点查） |
| 6 | 数据质量不变量：已支付/已发货/已退款订单金额 > 0 | `countIf(amount_cents = 0) FROM lakehouse.orders FINAL WHERE status IN ('paid','delivered','refunded')` | `0` | 与 `verify_e2e.sh` 第 4 步同口径；任何 `> 0` 视为上游契约破坏 |
| 7 | 端到端新鲜度（秒） | `dateDiff('second', max(ts), now64(3)) FROM lakehouse.events`（未用 FINAL） | 生产后立即查询：0–10 秒；空闲后查询会随时间增长 | 只取 `max(ts)`，FINAL 与否无影响；若流量已停，该值持续上升，不代表链路故障——应以“最近一次生产时间”为参照 |

补充查询（扩展，非仓库内置）：

```sql
-- A) 重复率巡检（最近 15 分钟）
SELECT sum(rows_total) AS total_rows, uniqExact(event_id) AS distinct_events,
       round(1 - uniqExact(event_id) / sum(rows_total), 6) AS dup_ratio
FROM lakehouse.events FINAL
WHERE ts >= now64(3) - INTERVAL 15 MINUTE;

-- B) 订单状态与版本自洽性：状态与版本号的合法组合（任何不在列表中的组合都值得排查）
SELECT status, version, count() AS orders
FROM lakehouse.orders FINAL
GROUP BY status, version
ORDER BY version, status;
-- 合法组合：created/1, paid/2, cancelled/2, delivered/3, refunded/4

-- C) 跨表核对：终态订单数 vs 支付事件覆盖（最近 1 小时）
SELECT
  (SELECT uniqExact(order_id) FROM lakehouse.orders FINAL
    WHERE status IN ('delivered', 'refunded')
      AND updated_at >= now64(3) - INTERVAL 1 HOUR) AS delivered_or_refunded_orders,
  (SELECT uniqExact(order_id) FROM lakehouse.order_paid FINAL
    WHERE paid_at >= now64(3) - INTERVAL 1 HOUR) AS paid_orders;
```

> 说明：上面的 A/B/C 是**示意扩展 SQL**，用于教学如何设计一致性巡检；仓库内置的校验仍以 `002_dashboard_queries.sql` 与 `verify_e2e.sh` 为准，其余属于上线前可补充的治理检查（见 §9.6）。

### 4.6 已知的设计取舍与 TTL 差异

| 现象 | 原因 | 影响 | 建议 |
| --- | --- | --- | --- |
| `orders` / `order_paid` 没有 TTL | 只有 `events_local` 定义了 `TTL toDateTime(ts) + INTERVAL 90 DAY DELETE`；派生表未设 TTL | 90 天后 `events` 被清理，但 `orders`/`order_paid` 仍保留至其分区合并触发（若设置 TTL 则不会）→ 派生表比源表活得久，长期会持续增长；`orders`/`order_paid` 可由 bronze 重建，不需要永久保留 | 生产给两张派生表加 `TTL toDateTime(updated_at/paid_at) + INTERVAL 180 DAY DELETE`（或按月份 `DROP PARTITION`）作为扩展（见 §13） |
| 跨 shard 状态分裂 | §4.3 | 多 shard 时状态计数偏大 | 用 `uniqExact` / 跨 shard `argMax`，或让分片键与订单对齐 |
| 脏 payload 生成空值行 | MV 的 `JSONExtract*` 默认值 | `order_id=''`、金额 0 的行可能进入状态表；若 `status='paid'` 会触发零金额不变量 | 在 `ParseFn` 增加订单业务字段校验（非空 `order_id`、`amount_cents > 0`、`version ≥ 1`），或 MV 增加 `WHERE JSONHas(payload, 'order_id')` |
| `events FINAL` 查询成本 | 去重排序键三列 + payload 字符串扫描 | 大时间范围慢 | 看板只查短窗口；长周期分析走 Iceberg silver/gold |
| MV 在复制表上触发 | 源是 `ReplicatedReplacingMergeTree` | 理论上存在对端副本重复触发/复制的极端场景（当前 ClickHouse 版本下由插入目的地单副本触发，目标复制表负责复制；如遇版本行为差异需实测确认） | 以 `orders FINAL` 精确口径兜底，并监控 `orders_local` 的 parts 与行数/唯一订单数比值 |

### 4.7 反模式清单（本实例如何避免）

| 反模式 | 为什么错 | 本实例的做法 |
| --- | --- | --- |
| MV 读 Distributed 表 `lakehouse.events` | 触发时再次扇出到所有 shard，重复写入且放大延迟 | MV 挂在 `events_local`，`TO` 本地表 |
| 用 `MergeTree`（非 Replacing）存订单状态 | at-least-once 重放后产生多行，无法“取最新” | `ReplicatedReplacingMergeTree` + 版本列 `updated_at` |
| 用处理时间作为状态版本列 | 晚到的旧事件会覆盖新状态 | 用事件时间 `ts` 作为版本列（Producer 保证同单内单调） |
| 状态表按 `updated_at` 分区 | 同一订单跨月更新会落不同分区，去重失效 | 按 `created_at` 分区（同单恒定），`updated_at` 只做版本列 |
| 不用 `FINAL` 就算 GMV / 订单数 | 合并未完成时重复计数、旧状态混入 | 精确查询一律 `FINAL`；趋势查询可放宽并标注口径 |
| 高频单条 INSERT | 每次一行 → 大量小 part、merge 追不上 | Dataflow 4 s 窗口 + `GroupIntoBatches`（最大 5000 行 / 2 s 缓冲）+ 64 桶并行 |
| 跨 shard JOIN 维表 | ClickHouse 分布式 JOIN 昂贵、网络放大 | 状态表与事实表冗余 `country/channel` 维度列，聚合不需要 JOIN |
| `Distributed` 异步写入后立即查 | 数据尚未落到所有 shard，看板短暂缺失 | `insert_distributed_sync=1`（代价是写入延迟） |
| 把 ClickHouse 当唯一事实源 | 90 天 TTL + 节点故障 | bronze + Iceberg 是事实源，ClickHouse 可回灌 |
| 用 `COUNT()` 判断去重后的订单量 | 合并前重复 | `uniqExact(order_id)` / `FINAL` |

---

## 5. 流式链路

### 5.1 生产级 Producer 代码走读（`examples/orders-realtime/producer/order_event_producer.py`）

该脚本模拟真实业务系统（订单 / 支付 / 履约服务）的发布客户端，全部特性都对齐生产要求；同时把生命周期生成逻辑与 Pub/Sub 客户端解耦，使其可以在没有 `google-cloud-pubsub` 依赖的环境下被单测（`tests/test_order_producer.py`）。

#### 5.1.1 可复现、可验证的订单生命周期生成

```python
COUNTRIES = [("US", 0.40), ("DE", 0.20), ("GB", 0.15), ("JP", 0.15), ("SG", 0.10)]
CHANNELS = [("web", 0.55), ("app", 0.35), ("marketplace", 0.10)]
ORDER_EVENT_TYPES = (
    "order_created", "order_paid", "shipment_delivered",
    "order_cancelled", "order_refunded",
)

def plan_order(rng, seq, run_id, refund_rate, cancel_rate) -> OrderPlan:
    created_ms = int(time.time() * 1000)
    order_id = f"ord-{run_id}-{seq:08d}"
    user_id = f"usr-{rng.randrange(1, 200_000):06d}"
    amount_cents = int(rng.lognormvariate(9.2, 0.8))
    amount_cents = max(500, min(amount_cents, 2_000_000))
    base = {
        "order_id": order_id, "user_id": user_id,
        "amount_cents": amount_cents, "currency": "USD",
        "country": weighted_choice(rng, COUNTRIES),
        "channel": weighted_choice(rng, CHANNELS),
        "created_at_ms": created_ms,
    }
    ...
    add_event("order_created", "created", 0, 1)
    if rng.random() < cancel_rate:
        add_event("order_cancelled", "cancelled", rng.randrange(200, 1200), 2)
        return OrderPlan(order_id=order_id, events=events)
    add_event("order_paid", "paid", rng.randrange(100, 800), 2)
    delivered_offset = rng.randrange(600, 2000)
    add_event("shipment_delivered", "delivered", delivered_offset, 3)
    if rng.random() < refund_rate:
        add_event("order_refunded", "refunded", delivered_offset + rng.randrange(200, 1000), 4)
    return OrderPlan(order_id=order_id, events=events)
```

要点：

- **确定性**：`--seed` 固定 `random.Random` 后，订单金额、国家、渠道、时间偏移完全可复现；`run_id` 默认取 UTC 时间戳 `YYYYMMDDHHMMSS`，也可显式传入，保证多次压测的 `order_id` 不冲突（同 `run_id` 重跑会生成相同 `order_id` 与 `event_id`，正好用于验证幂等去重）。
- **金额分布**：对数正态模拟真实客单价（中位数 e^9.2 ≈ $98.9，均值 e^(9.2+0.8²/2) ≈ $136.2），并截断到 $5–$20,000，避免异常值破坏容量估算。
- **同单内 `created_at_ms` 恒定、偏移单调**：`ts = created_ms + offset_ms`，偏移量都在 `[0, 2000]` ms 级别；`event_id = f"{order_id}:{event_type}:{version}"`。
- **`OrderPlan` 为 frozen dataclass**：计划一旦生成不可变，便于并发发布与断言。

#### 5.1.2 批量、排序键与流控背压

```python
from google.cloud import pubsub_v1   # 延迟导入：无 pubsub 依赖也能跑单测

publisher = pubsub_v1.PublisherClient(
    batch_settings=pubsub_v1.types.BatchSettings(
        max_messages=100,
        max_bytes=1_000_000,
        max_latency=0.05,
    ),
    publisher_options=pubsub_v1.types.PublisherOptions(
        enable_message_ordering=True,
        flow_control=pubsub_v1.types.PublishFlowControl(
            message_limit=args.max_outstanding,        # 默认 1000 条在途
            byte_limit=10 * 1024 * 1024,               # 10 MB 在途
            limit_exceeded_behavior=pubsub_v1.types.LimitExceededBehavior.BLOCK,
        ),
    ),
)

future = publisher.publish(
    topic_path, data,
    ordering_key=plan.order_id,          # 同订单事件按发布顺序投递
    event_type=event["event_type"],      # 顺带写入消息属性，便于排障与过滤
)
future.add_done_callback(lambda f, et=event["event_type"]: on_publish(f, et))
```

| 配置 | 取值 | 作用 |
| --- | --- | --- |
| `BatchSettings.max_messages` | 100 | 每批最多 100 条，降低小消息 RPC 次数 |
| `BatchSettings.max_bytes` | 1 MB | 每批字节上限（略低于 1 MB 安全边际） |
| `BatchSettings.max_latency` | 0.05 s | 低流量时最多等 50 ms 即发送，控制延迟 |
| `enable_message_ordering` | `True` | 开启客户端排序：同 `ordering_key` 的消息按发布顺序送达（本仓库订阅 `lakehouse-<env>-events-stream` 已设置 `enable_message_ordering = true`） |
| `PublishFlowControl.message_limit` | `--max-outstanding`，默认 1000 | 在途消息数达到上限时阻塞 `publish()` 调用（`BLOCK`），形成背压、防止内存无限增长 |
| `PublishFlowControl.byte_limit` | 10 MB | 在途字节上限，防止大 payload 场景内存爆掉 |
| `limit_exceeded_behavior` | `BLOCK` | 阻塞而不是抛出 `FlowControlLimitError`，生产发布更平稳（代价是可能拖慢生产节奏） |
| `ordering_key` | `plan.order_id` | 同一订单的所有生命周期事件共享 key，避免同订单内乱序；不同订单互不阻塞 |
| 消息属性 `event_type` | 事件类型字符串 | 不影响主链路，供排障、订阅过滤与指标使用 |

#### 5.1.3 回调统计与优雅退出

```python
stats = {"success": 0, "failed": 0, "by_type": {t: 0 for t in ORDER_EVENT_TYPES}}

def on_publish(future, event_type: str) -> None:
    try:
        future.result()
    except Exception as exc:
        with lock:
            stats["failed"] += 1
        LOGGER.error("publish failed event_type=%s error=%s", event_type, exc)
        return
    with lock:
        stats["success"] += 1
        stats["by_type"][event_type] += 1

signal.signal(signal.SIGTERM, request_stop)
signal.signal(signal.SIGINT, request_stop)

try:
    while not stop_event.is_set() and (args.orders == 0 or published_orders < args.orders):
        ...
        while len(pending) > args.max_outstanding:
            oldest = pending.popleft()
            try:
                oldest.result(timeout=120)
            except Exception:
                pass   # 失败统一由回调计数
finally:
    LOGGER.info("waiting for in-flight publishes, run_id=%s", run_id)
    for future in list(pending):
        try:
            future.result(timeout=120)
        except Exception:
            pass
    publisher.stop()
```

- **回调**：每个 `publish` future 注册 `on_publish`，成功/失败分别累加并结构化日志（JSON 格式行，与 Cloud Logging 兼容）；失败不抛到主循环，而是计数后以退出码 `1` 结束。
- **背压**：主循环保持 `pending` 队列，超过 `--max-outstanding` 后弹出最旧 future 并 `result(timeout=120)` 等待，既限制内存，也让发布速率与 Pub/Sub 处理能力自适应；`BLOCK` 流控是第二道保险。
- **优雅退出**：捕获 `SIGTERM`/`SIGINT` 后仅置位 `stop_event`（不再生成新订单），`finally` 中等待所有在途 future 完成、再 `publisher.stop()` 刷新批次；配合 K8s `terminationGracePeriodSeconds: 60`（[k8s/producer-deployment.yaml](../../../examples/orders-realtime/k8s/producer-deployment.yaml)），保证 Pod 被驱逐/滚动时**零丢失、零失败发布**。
- **限速**：按订单限速（`--rate` 默认 500 单/s），用 `next_order_at` 与 `stop_event.wait(min(..., 0.5))` 实现可被信号中断的节奏控制；`--orders 0` 表示持续运行直到收到信号（GKE 形态使用该模式）。
- **输出**：结束时向 stdout 打印一行 JSON 摘要：

```json
{"run_id": "20261220010101", "orders": 1000, "events_ok": 3030, "events_failed": 0,
 "events_by_type": {"order_created": 1000, "order_paid": 980, "shipment_delivered": 980,
 "order_cancelled": 20, "order_refunded": 50},
 "duration_seconds": 2.104, "orders_per_second": 475.3}
```

（`events_ok` 会随随机抽样的取消/退款比例略偏离 3030，例如 3010–3050；失败时退出码为 1。）

#### 5.1.4 命令行参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--project` | 必填 | GCP 项目 ID |
| `--topic` | 必填 | topic ID（非完整路径），例如 `lakehouse-dev-events-raw` |
| `--orders` | `1000` | 订单数；`0` 表示持续运行直到收到信号（GKE 形态） |
| `--rate` | `500.0` | 每秒订单数（按订单限速） |
| `--run-id` | 空 → UTC `%Y%m%d%H%M%S` | 订单 ID 前缀；同一 `run_id` 重跑产生相同 `order_id` |
| `--refund-rate` | `0.05` | 签收后退款概率 |
| `--cancel-rate` | `0.02` | 下单后取消概率 |
| `--seed` | `None` | 随机种子（可复现） |
| `--max-outstanding` | `1000` | 在途消息上限（流控 `message_limit` 与背压队列阈值共用） |
| `--log-level` | `INFO` | 日志级别 |

`Makefile` 中 `make e2e-produce` 等价于：

```bash
python examples/orders-realtime/producer/order_event_producer.py \
  --project=$(PROJECT_ID) --topic=lakehouse-$(ENVIRONMENT)-events-raw \
  --orders=$(E2E_ORDERS) --rate=$(E2E_RATE)     # 默认 1000 单、500 单/秒
```

```mermaid
flowchart TD
    S["启动: 解析参数, 校验 --orders>=0 且 --rate>0"] --> L["延迟导入 pubsub_v1<br/>构造 PublisherClient<br/>BatchSettings 100条/1MB/50ms<br/>FlowControl 1000条/10MB/BLOCK"]
    L --> IDLE{"stop_event 已置位?<br/>已达 --orders?"}
    IDLE -->|"是"| DRAIN["finally: 等待所有 pending future<br/>(timeout=120s) → publisher.stop()"]
    IDLE -->|"否"| RATE{"到达 next_order_at?"}
    RATE -->|"未到"| WAIT["stop_event.wait(min(剩余时间, 0.5s))"] --> IDLE
    RATE -->|"到达"| PLAN["plan_order() 生成 2-4 个事件<br/>event_id / ts / payload"]
    PLAN --> PUB["publish(ordering_key=order_id)<br/>注册回调 on_publish"]
    PUB --> Q{"len(pending) > max_outstanding?"}
    Q -->|"是"| POP["popleft 最旧 future<br/>result(timeout=120)"]
    POP --> Q
    Q -->|"否"| IDLE
    DRAIN --> OUT["打印 JSON 摘要<br/>failed>0 → 退出码 1"]
    SIG["SIGTERM / SIGINT"] -.->|"request_stop()"| IDLE
```

### 5.2 既有的 Dataflow 流式管道（无需改动即可承接订单事件）

订单事件与平台通用事件契约完全一致，因此**仓库现有的 `pipelines/streaming/ingest.py` 无需任何改动**就能消费本实例的事件。管道结构（详见 [03 课程](../03-streaming-pubsub-dataflow/zh.md) 第 5 章）：

```python
parsed = (
    pipeline
    | "ReadPubSub" >> ReadFromPubSub(subscription=known_args.input_subscription)
    | "Parse" >> beam.ParDo(ParseFn()).with_outputs("dead_letter", main="parsed")
)
events = parsed.parsed

# 分支 A：bronze（60s 窗口 → Zstd Parquet）
(events
 | "BronzeWindow" >> beam.WindowInto(FixedWindows(known_args.bronze_window_seconds))
 | "BronzeRecord" >> beam.Map(to_parquet_record)
 | "WriteBronze" >> WriteToParquet(
       file_path_prefix=known_args.bronze_path.rstrip("/") + "/events",
       schema=EVENTS_SCHEMA, file_name_suffix=".parquet", codec="zstd",
       num_shards=known_args.bronze_num_shards))

# 分支 B：死信（GCS jsonl）
(parsed.dead_letter
 | "DeadLetterWindow" >> beam.WindowInto(FixedWindows(known_args.bronze_window_seconds))
 | "WriteDeadLetter" >> WriteToText(
       file_path_prefix=known_args.dead_letter_path.rstrip("/") + "/dead-letter",
       file_name_suffix=".jsonl", num_shards=1))

# 分支 C：ClickHouse（4s 窗口 + 2s 缓冲 + 64 桶 GroupIntoBatches → HTTP 8123）
(events
 | "ClickHouseWindow" >> beam.WindowInto(FixedWindows(known_args.clickhouse_window_seconds))
 | "ClickHouseShardKey" >> beam.Map(shard_event, num_shards=known_args.clickhouse_shards)
 | "ClickHouseBatch" >> beam.GroupIntoBatches.WithShardedKey(
       batch_size=known_args.clickhouse_batch_size,
       max_buffering_duration_secs=known_args.clickhouse_max_buffering_seconds)
 | "WriteClickHouse" >> beam.ParDo(ClickHouseWriter(
       host=..., port=8123, database="lakehouse", table="events",
       username="lakehouse", project=project,
       secret_id="lakehouse-dev-clickhouse-password")))
```

与订单实例相关的关键参数（`Makefile` 的 `STREAM_ARGS` 全部传值，默认值来自 `ingest.py::build_parser`）：

| 参数 | Makefile 传入值 | 默认值 | 对订单实例的意义 |
| --- | --- | --- | --- |
| `--input_subscription` | `projects/<p>/subscriptions/lakehouse-<env>-events-stream` | 必填 | 消费订单事件；不直接填 topic，避免临时订阅不可观测 |
| `--bronze_path` | `gs://<bucket>/bronze/events` | 必填 | gold 的原始事实来源 |
| `--dead_letter_path` | `gs://<bucket>/deadletter/events` | 必填 | 坏消息隔离 |
| `--clickhouse_host` | `$(CLICKHOUSE_HOST)`（由 `kubectl get svc clickhouse` 取 ILB IP） | 必填 | 必须和 Dataflow worker 同 VPC |
| `--clickhouse_database` / `--clickhouse_table` | `lakehouse` / `events` | `lakehouse` / `events` | 写入入口表（Distributed），MV 在其本地表上触发 |
| `--clickhouse_user` | `lakehouse` | `lakehouse` | 写入账号（非 `reader`） |
| `--clickhouse_secret` | `lakehouse-<env>-clickhouse-password` | 空 | worker 在 `setup()` 中从 Secret Manager 读取 `versions/latest` |
| `--bronze_window_seconds` | 未传 | `60` | 1,440 窗口/日 → bronze 文件数量 |
| `--bronze_num_shards` | 未传 | `1` | 每窗口文件数 |
| `--clickhouse_window_seconds` | 未传 | `4` | 窗口生命周期，控制状态大小与写入节奏 |
| `--clickhouse_batch_size` | 未传 | `5000` | 每批上限；订单实例单桶每窗口远小于该值，实际由缓冲定时器触发 |
| `--clickhouse_max_buffering_seconds` | 未传 | `2.0` | 低流量时的最大批量等待 |
| `--clickhouse_shards` | 未传 | `DEFAULT_CLICKHOUSE_SHARDS = 64` | `crc32(event_id) % 64` 分桶，决定并发插入数 |
| `--max_num_workers` | `STREAM_MAX_WORKERS`，默认 `2` | — | 生产建议 4（§5.4） |
| `--worker_machine_type` | `n1-standard-2` | — | 可换 `n2-standard-4`（`STREAM_WORKER_MACHINE_TYPE`） |
| `--disk_size_gb` | `30` | — | Streaming Engine 下状态不落本地盘 |
| `--requirements_file` / `--setup_file` | `pipelines/streaming/requirements.txt` / `setup.py` | — | worker 安装 `apache-beam[gcp]==2.78.0`、`clickhouse-connect==1.14.0` 并打包 `transforms.py` |

```mermaid
sequenceDiagram
    autonumber
    participant PR as Producer
    participant PS as Pub/Sub subscription
    participant RD as ReadFromPubSub
    participant PF as ParseFn
    participant BW as WriteBronze (60s 窗口)
    participant CW as ClickHouseWriter (4s 窗口, 64 桶)
    participant EV as lakehouse.events → events_local
    participant MV as 物化视图
    participant TB as orders_local / order_paid_local
    participant BI as reader 看板查询

    PR->>PS: publish 订单生命周期事件 (ordering_key=order_id)
    PS->>RD: StreamingPull 投递（未 ack 保留 7 天）
    RD->>PF: 原始 bytes
    alt 契约校验通过
        PF->>BW: 归一化事件 dict
        BW->>BW: 窗口关闭后写 gs://bucket/bronze/events/events-*.parquet (Zstd)
        PF->>CW: 归一化事件 dict
        CW->>CW: 窗口 4s + 2s 缓冲 + crc32(event_id)%64 分桶
        CW->>EV: insert(5 列, insert_distributed_sync=1)
        EV->>MV: 新块触发
        MV->>TB: TO 本地表写入（同 shard）
        Note over RD,PS: bundle 成功后 Dataflow ack
    else ParseError
        PF-->>BW: (不进入)
        PF->>PF: 侧输出 dead_letter
        PF->>BW: 写 gs://bucket/deadletter/events/*.jsonl
        Note over RD,PS: 消息仍被 ack（应用层隔离）
    end
    BI->>TB: SELECT ... FINAL（秒级可查）
    BI->>EV: SELECT ... FINAL（新鲜度/吞吐）
```

### 5.3 延迟路径分解

```mermaid
flowchart LR
    A["1. publish 批量<br/>BatchSettings 最大等 50ms<br/>典型 5–50 ms"] --> B["2. Pub/Sub 投递到 StreamingPull<br/>长连接批量推送<br/>典型 50–300 ms"]
    B --> C["3. ParseFn + 窗口对齐<br/>FixedWindows 4s：等窗口水位线推进<br/>典型 1–4 s（P95 2–5 s）"]
    C --> D["4. GroupIntoBatches 缓冲<br/>max_buffering 2s 或满 5000 行<br/>典型 0–2 s"]
    D --> E["5. HTTP 插入 + 同步写 Distributed + MV<br/>insert_distributed_sync=1, 2s 窗口内 ~32 批/s<br/>典型 50–500 ms"]
    E --> F["6. 查询可见（FINAL）<br/>合并后台异步进行, FINAL 即时精确<br/>典型 ms–s 级"]
    F --> G["合计典型 2–6 s<br/>P95 ≤ 15 s SLO<br/>长尾: worker 冷启动 / 重试 30–60 s"]
```

| 段 | 组成 | 典型值 | 长尾原因 | 优化手段 |
| --- | --- | --- | --- | --- |
| 1 发布批次 | `max_latency=0.05 s`；低速率时单条即发 | 5–50 ms | 客户端背压 `BLOCK` 阻塞 | 调整 `max_latency`（权衡 RPC 成本） |
| 2 Pub/Sub 投递 | StreamingPull 双向流批量 | 50–300 ms | 订阅积压、ack deadline 重投 | 监控 `num_undelivered_messages`；增加 worker |
| 3 解析与窗口 | JSON 解析 + 校验 + `FixedWindows(4)` | 1–4 s（含水位线推进） | 事件时间受 subscribe 时 publish time 驱动；worker 扩容启动慢（30 s–2 min） | 减小 `--clickhouse_window_seconds`（如 2 s）代价是更多小批；保持默认 |
| 4 批量缓冲 | `max_buffering_duration_secs=2.0` | 0–2 s | 与窗口边界叠加可能接近 6 s | 降到 1 s（更多小批、更多 parts）或提高（更低 parts 压力、更高延迟） |
| 5 写入与 MV | `insert_distributed_sync=1`；同步等待各 shard + 本地 MV 插入 | 50–500 ms | ClickHouse 合并/写入排队、parts 过多触发 delay_insert | 监控 `system.parts`、`FailedInsertQuery`；增加 shard 或降低桶数 |
| 6 查询 | `FINAL` 合并读 | 10 ms–1 s（窗口内数据量） | 扫描历史分区（未裁剪）、parts 过多 | 查询带时间条件；短窗口；看板预聚合 |

> `verify_e2e.sh` 把新鲜度阈值设成 120 s，是“覆盖上述长尾、保证脚本在真实网络下不抖动”的运维阈值，而不是正常延迟目标；正常链路 P95 应在 15 s 以内。

### 5.4 容量与参数调优

| 旋钮 | 默认（开发） | 生产建议 | 依据与代价 |
| --- | --- | --- | --- |
| `STREAM_MAX_WORKERS` | `2` | `4`–`8` | 峰值 1,060 events/s；单 worker 约 300–600 events/s。方法：`make stream-update STREAM_MAX_WORKERS=4`（原地更新不中断） |
| `STREAM_WORKER_MACHINE_TYPE` | `n1-standard-2` | `n2-standard-4` | 更多 vCPU 提升解析与写吞吐；代价是单价上升，需以 Backlog/System Lag 校准 |
| `--clickhouse_window_seconds` | `4` | 保持 4 | 缩短可降延迟但状态更小更碎、小批更多；延长的代价是延迟增加 |
| `--clickhouse_batch_size` | `5000` | 保持或下调（如 2000） | 单批过大导致插入耗时抖动；订单实例单桶每窗口 30–70 行，达不到上限，参数基本不生效 |
| `--clickhouse_max_buffering_seconds` | `2.0` | 2.0（低流量）或 4.0（高峰控 parts） | 每桶每 2 s 一次插入 → 64 桶 ≈ 32 次/s 全集群；把桶数降到 16 或把缓冲调到 4 s 可把插入频次降到 8–16 次/s，代价是延迟增加 1–2 s |
| `--clickhouse_shards` | `64` | `16`–`32`（高吞吐时保持 64） | 桶数是并行度与插入频次的平衡；桶少 → 每桶行数多、插入少、parts 少、并行低 |
| `--bronze_window_seconds` | `60` | 保持 60；流量大时 120–300 | 窗口越小文件越多（1,440/日）；文件过多影响 `bronze_to_iceberg.py` 读性能；改动需 `stream-deploy`/`stream-update`（需检查兼容性） |
| `--bronze_num_shards` | `1` | 1–4 | 每窗口输出文件数 = shards；与批处理读并行相关 |
| ClickHouse shard / replica | `1×1` | `2×2` + Keeper 3 | 写并行与 HA；改 shard 需按 [docs/operations.md](../../../docs/operations.md) §6 规划 reshard |
| ClickHouse 资源 | 1–3 CPU / 4–12 GiB | 请求 2 CPU/8 GiB，上限 6 CPU/24 GiB | 生产 overlay 已配置，按观察到的内存峰值调整 |
| 写入口语义 | `insert_distributed_sync=1` | 保持 1（除非回灌/压测） | 关闭后写入更快但可见性变成最终一致；回灌时临时关闭以提吞吐（[docs/operations.md](../../../docs/operations.md) §3） |

容量决策顺序（从现象反推配置）：

```mermaid
flowchart TD
    A["现象: 新鲜度 SLO 不达标"] --> B{"PubMed 订阅积压<br/>num_undelivered_messages 持续增长?"}
    B -->|"是"| C{"Dataflow System Lag 高<br/>且 worker 达 max_num_workers?"}
    C -->|"是"| D["提高 STREAM_MAX_WORKERS<br/>或换 n2-standard-4<br/>make stream-update"]
    C -->|"否"| E{"ClickHouse 写入慢?<br/>FailedInsertQuery / parts 过多"}
    E -->|"是"| F["降 --clickhouse_shards 或抬缓冲<br/>扩容 ClickHouse shard/节点<br/>检查 Merge 延迟"]
    B -->|"否"| G{"数据已到达但查询慢?"}
    G -->|"是"| H["检查 system.query_log/<br/>FINAL 范围/分区裁剪/并发"]
    G -->|"否"| I["检查上游生产节拍与<br/>verify 阈值(空闲时新鲜度自然变大)"]
```

### 5.5 死信处理与回放

操作步骤与 [docs/operations.md](../../../docs/operations.md) §7.1 一致，订单实例的补充点：

```bash
# 1) 查看 GCS 死信文件（应用层 ParseError）
gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 5
gcloud storage cat "gs://${BUCKET}/deadletter/events/<latest>.jsonl" | head -n 5
# 输出每行: {"error": "missing required field: ts", "raw": "{...截断到2000字符}"}

# 2) 查看 Pub/Sub DLQ 订阅（传输层 5 次失败）
gcloud pubsub subscriptions pull "lakehouse-${ENVIRONMENT}-events-dlq-sub" \
  --project "$PROJECT_ID" --limit=20 --auto-ack

# 3) 修复上游或解析规则后回放：把修复后的消息重新发布到主 topic
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" --message='<修复后的事件 JSON>'
```

- **修复后再回放**：原始事件若能修正（例如补上缺失的 `ts`），重新发布即可；由于下游全部幂等，回放不会重复计数。
- **不要直接删除 DLQ 消息**：DLQ 保留 7 天，是排障证据；确认无用后再 ack。
- 订单实例中，“坏消息”大概率来自上游 Producer 契约变更或人工误发（如误用 `gcloud pubsub topics publish` 发了缺 `payload.order_id` 的消息——它不会被 `ParseError` 拒绝，而会进入 ClickHouse 产生空值行，见 §4.6/§9.6 扩展校验）。

### 5.6 测试保障

`make test` 当前 30 个用例，其中与本实例直接相关的两组：

| 测试文件 | 覆盖点 | 示例 |
| --- | --- | --- |
| [tests/test_order_producer.py](../../../tests/test_order_producer.py) | 正常路径 3 事件、取消路径 2 事件、退款路径 4 事件、契约不变量（`source`、`created_at_ms` 恒定、金额范围、`status` 与 `event_type` 对应、`event_id` 命名、`version`/`ts` 单调、`event_id` 唯一）、同种子确定性、`weighted_choice` 分布 | `test_contract_invariants`、`test_is_deterministic_for_same_seed` |
| [tests/test_transforms.py](../../../tests/test_transforms.py) | 缺省字段、epoch 秒/毫秒/ISO-8601（含无时区按 UTC）、`payload` 确定性序列化、`payload` 字符串原样保留、非法 JSON/非对象/缺字段/空 `event_id`/坏 `ts`/超长字段的拒绝、字段在边界长度被接受、`shard_key` 稳定与范围 | `test_payload_object_is_serialized_deterministically`、`test_rejects_oversized_fields` |

因为 Producer 把 `google.cloud.pubsub_v1` 放在 `main()` 内延迟导入，单测无需安装 Pub/Sub 客户端即可导入 `plan_order` / `weighted_choice`；这是“可测试性驱动设计”的一个小例子。

---

## 6. 离线 Gold 链路

### 6.1 定位与输入输出

`examples/orders-realtime/pipelines/orders_gold.py` 是 Dataproc Serverless PySpark 作业：

- **输入**：Iceberg 表 `lakehouse.silver.events`（由每日批处理从 bronze 合并而来），按事件时间 `ts` 过滤出某个 UTC 自然日 `[date 00:00:00Z, date+1 00:00:00Z)` 的事件；
- **处理**：仅保留订单类事件 → 按 `event_id` 去重 → 用显式 `StructType` 解析 `payload` → 按 `country, channel` 条件聚合；
- **输出**：Iceberg 表 `lakehouse.gold.daily_order_metrics`（`PARTITIONED BY (metric_date)`，format-version 2，Parquet + Zstd），按 `(metric_date, country, channel)` 做 `MERGE INTO`；
- **质量门禁**：输入无订单指标时默认失败（`--allow-empty` 才放行）；跑完后从 gold 表读回该日期校验行数与金额合计。

提交方式：复用通用 Cloud Workflows（[infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)），由 `make gold-run` 传入 `GOLD_WORKFLOW_DATA`：

```make
GOLD_DATE ?= $(shell date -u +%F)
GOLD_WORKFLOW_DATA := {$(WORKFLOW_COMMON),\
  "main_python_file_uri":"gs://$(BUCKET)/pipelines/orders_gold.py",\
  "batch_args":["--catalog=$(CATALOG_ID)","--warehouse=bl://projects/$(PROJECT_ID)/catalogs/$(CATALOG_ID)",\
  "--project=$(PROJECT_ID)","--table=$(CATALOG_ID).gold.daily_order_metrics",\
  "--source-table=$(CATALOG_ID).silver.events","--date=$(GOLD_DATE)"],\
  "properties":{$(WORKFLOW_PROPERTIES)}}

gold-run: ## 运行 Gold 作业（Iceberg silver -> gold 每日订单经营指标）
	gcloud workflows run $(WORKFLOW_NAME) --location=$(REGION) --project=$(PROJECT_ID) --data='$(GOLD_WORKFLOW_DATA)'
```

其中 `WORKFLOW_COMMON` 提供 `project_id / region / runtime_version=2.3 / runtime_service_account=lakehouse-batch@...`；`WORKFLOW_PROPERTIES` 提供 Iceberg Spark runtime 4.0_2.13:1.10.1、`iceberg-gcp-bundle:1.10.1`、Iceberg Spark extensions、REST catalog 配置与 `GCSFileIO`。代码发布由 `make publish-example` 完成（`gcloud storage cp examples/orders-realtime/pipelines/orders_gold.py gs://$(BUCKET)/pipelines/orders_gold.py`）。

```mermaid
sequenceDiagram
    autonumber
    participant OP as 运维 / make gold-run
    participant WF as Cloud Workflows<br/>lakehouse-dev-spark-batch
    participant DP as Dataproc Serverless<br/>PySpark runtime 2.3
    participant SM as lakehouse.silver.events<br/>(Iceberg)
    participant GD as lakehouse.gold.daily_order_metrics
    participant BL as BigLake REST Catalog

    OP->>WF: gcloud workflows run --data=GOLD_WORKFLOW_DATA
    WF->>DP: batches.create (pysparkBatch + runtimeConfig.properties)
    DP->>BL: 建立 REST catalog 会话（biglake.editor）
    DP->>SM: 读取 ts ∈ [date, date+1) 的事件（Spice/分区裁剪）
    SM-->>DP: 当日订单类事件
    DP->>DP: dropDuplicates(event_id) → from_json(payload, StructType) → groupBy(country, channel)
    alt 聚合结果为空且未传 --allow-empty
        DP-->>WF: 非零退出（质量门禁）
        WF-->>OP: 工作流失败，返回错误
    else 有数据
        DP->>BL: CREATE NAMESPACE/TABLE IF NOT EXISTS gold.daily_order_metrics
        DP->>GD: MERGE INTO ... ON metric_date,country,channel (UPDATE SET * / INSERT *)
        DP->>GD: 读回该 metric_date 的行数 / orders_paid / paid_amount_cents
        DP-->>WF: 成功，打印 merged=... rows_for_date=...
        WF-->>OP: "Dataproc batch finished: ..."
    end
```

### 6.2 代码走读

#### 6.2.1 参数与 UTC 日期窗口

```python
parser.add_argument("--catalog", required=True)
parser.add_argument("--warehouse", required=True)
parser.add_argument("--project", required=True)
parser.add_argument("--table", default="lakehouse.gold.daily_order_metrics")
parser.add_argument("--source-table", default="lakehouse.silver.events")
parser.add_argument("--date", default="", help="UTC 日期 YYYY-MM-DD，默认当天")
parser.add_argument("--rest-uri", default="https://biglake.googleapis.com/iceberg/v1/restcatalog")
parser.add_argument("--allow-empty", action="store_true", help="允许当天无订单数据（默认失败）")

metric_date = date.fromisoformat(args.date) if args.date else datetime.now(timezone.utc).date()
start = datetime(metric_date.year, metric_date.month, metric_date.day, tzinfo=timezone.utc)
end = start + timedelta(days=1)

events_df = spark.table(args.source_table).filter(
    (F.col("ts") >= F.lit(start).cast("timestamp"))
    & (F.col("ts") < F.lit(end).cast("timestamp"))
).cache()
input_count = events_df.count()
print(f"[orders-gold] source={args.source_table} date={metric_date} events={input_count}", flush=True)
```

- **日期窗口为左闭右开 UTC**：`[date 00:00Z, date+1 00:00Z)`；`--date` 缺省取执行机 UTC 当天（与 `Makefile` 的 `GOLD_DATE ?= $(shell date -u +%F)` 对齐，跨时区估值不会错位）。
- **表名校验**：`--table` 必须是 `<catalog>.<namespace>.<table>` 三段式，且第一段必须等于 `--catalog`，否则直接 `SystemExit`——保证 `MERGE` 目标与 catalog 配置一致（命名空间从表名切分得到 `gold`）。
- **`events_df.count()`** 用于日志输出与可观测（有多少事件参与计算）。`events_df` 已在读取时 `cache()`：`count()` 首次物化当天分区缓存，随后的 `build_daily_metrics` 聚合复用同一缓存，避免对 Iceberg 做二次扫描；作业结束时随 `spark.stop()` 释放。

#### 6.2.2 Spark 与 Iceberg REST Catalog 会话

```python
SparkSession.builder.appName("lakehouse-orders-gold")
    .config(f"spark.sql.catalog.{args.catalog}", "org.apache.iceberg.spark.SparkCatalog")
    .config(f"spark.sql.catalog.{args.catalog}.type", "rest")
    .config(f"spark.sql.catalog.{args.catalog}.uri", args.rest_uri)
    .config(f"spark.sql.catalog.{args.catalog}.warehouse", args.warehouse)
    .config(f"spark.sql.catalog.{args.catalog}.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO")
    .config(f"spark.sql.catalog.{args.catalog}.header.x-goog-user-project", args.project)
    .config("spark.sql.defaultCatalog", args.catalog)
    .getOrCreate()
```

与 `bronze_to_iceberg.py` 的 catalog 配置完全一致（REST catalog + `bl://projects/<project>/catalogs/<catalog>` warehouse + GCSFileIO + 计费/配额项目头 `x-goog-user-project`），区别只是 `appName` 与业务逻辑。

#### 6.2.3 去重、显式 Schema 解析与条件聚合

```python
ORDER_PAYLOAD_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("user_id", StringType()),
    StructField("status", StringType()),
    StructField("amount_cents", LongType()),
    StructField("currency", StringType()),
    StructField("country", StringType()),
    StructField("channel", StringType()),
    StructField("version", IntegerType()),
    StructField("created_at_ms", LongType()),
])

parsed = (
    events_df.filter(F.col("event_type").isin(*ORDER_EVENT_TYPES))
    .dropDuplicates(["event_id"])
    .select("event_id", "event_type", "ts", F.from_json("payload", ORDER_PAYLOAD_SCHEMA).alias("p"))
    .filter(F.col("p.order_id").isNotNull())
    .select("event_id", "event_type",
            F.col("p.order_id").alias("order_id"),
            F.col("p.user_id").alias("user_id"),
            F.col("p.amount_cents").alias("amount_cents"),
            F.col("p.country").alias("country"),
            F.col("p.channel").alias("channel"))
)

def count_orders(event_type: str):
    return F.countDistinct(F.when(F.col("event_type") == event_type, F.col("order_id")))

def sum_amount(event_type: str):
    return F.sum(F.when(F.col("event_type") == event_type, F.col("amount_cents")).otherwise(0))

return parsed.groupBy("country", "channel").agg(
    count_orders("order_created").alias("orders_created"),
    count_orders("order_paid").alias("orders_paid"),
    count_orders("order_cancelled").alias("orders_cancelled"),
    count_orders("order_refunded").alias("orders_refunded"),
    count_orders("shipment_delivered").alias("orders_delivered"),
    sum_amount("order_paid").cast("bigint").alias("paid_amount_cents"),
    sum_amount("order_refunded").cast("bigint").alias("refund_amount_cents"),
    F.countDistinct(F.when(F.col("event_type") == "order_paid", F.col("user_id"))).alias("unique_buyers"),
).select(
    F.lit(metric_date).cast("date").alias("metric_date"),
    F.coalesce(F.col("country"), F.lit("unknown")).alias("country"),
    F.coalesce(F.col("channel"), F.lit("unknown")).alias("channel"),
    ...,
    F.current_timestamp().alias("updated_at"),
)
```

逐项说明：

| 步骤 | 写法 | 作用与原因 |
| --- | --- | --- |
| 事件类型过滤 | `filter(event_type.isin(*ORDER_EVENT_TYPES))` | 忽略平台上的其他事件类型，只统计订单生命周期事件 |
| 去重 | `dropDuplicates(["event_id"])` | 容忍 silver 中因重放/重跑产生的同一 `event_id` 多行；`event_id` 在订单内唯一（§3.1） |
| 显式 Schema | `F.from_json("payload", ORDER_PAYLOAD_SCHEMA)` | 不用 `spark.read.json` 的隐式推断：显式类型（金额 `LongType`、版本 `IntegerType`）避免类型漂移；解析失败返回 null 结构体而不是抛错 |
| 过滤坏 payload | `filter(p.order_id.isNotNull())` | 过滤掉没有 `order_id` 的订单类事件（例如上游不完整消息）；补充防御：可加 `amount_cents > 0`（扩展项） |
| 条件计数 | `countDistinct(when(event_type = X, order_id))` | 一条 `groupBy` 同时算出 5 种 `event_type` 对应的去重订单数；`when` 不匹配时为 null，`countDistinct` 自动忽略 null |
| 条件求和 | `sum(when(event_type = X, amount_cents).otherwise(0))` | 支付金额只累加 `order_paid`，退款金额只累加 `order_refunded`；`otherwise(0)` 防止 null 传播 |
| 去重买家 | `countDistinct(when(event_type = "order_paid", user_id))` | “去重买家数”口径定义为“当日有支付行为的买家”；用 `user_id` 伪匿名标识 |
| 维度兜底 | `coalesce(country, "unknown")` / `coalesce(channel, "unknown")` | 防止维度为 null 时 `MERGE` 键匹配失败（SQL 中 null 不等于 null），把未知归入 `unknown` 组，保证幂等 |
| 日期列 | `F.lit(metric_date).cast("date")` | 分区列，来自参数而非数据，确保跨天回刷时写入指定分区 |
| `updated_at` | `F.current_timestamp()` | 记录本次聚合时间，便于判断某分区最后一次刷新时间 |

#### 6.2.4 空输入质量门禁

```python
metrics_df = build_daily_metrics(events_df, metric_date).cache()
metrics_count = metrics_df.count()
if metrics_count == 0 and not args.allow_empty:
    raise SystemExit(
        f"[orders-gold] no order metrics for {metric_date} in {args.source_table}; "
        "check upstream pipeline or pass --allow-empty"
    )
```

- **设计意图**：防止“上游断流 / silver 空分区 / 日期参数写错”导致作业把空数据当成功写入（甚至用空结果覆盖）；默认失败以便告警与人工介入。
- `--allow-empty`：用于明确知道某天无订单（例如业务停摆、测试环境）时放行；注意此时若 `metrics_count == 0`，后续 `MERGE` 会以空 source 执行（不删数据、不写数据），读回校验会输出 `merged=0 rows_for_date=<现有行数>`。
- `metrics_df.cache()` 避免 MERGE 之后的读回校验重复计算；结束时 `unpersist()`。
- `Makefile` 的 `GOLD_WORKFLOW_DATA` 未传 `--allow-empty`；需要放行时手动构造 `gcloud workflows run ... --data=...`（或扩展 Makefile 增加变量）。

#### 6.2.5 建表、MERGE 幂等与读回校验

```python
ensure_gold_table(spark, catalog, namespace, args.table)
metrics_df.createOrReplaceTempView("staged_daily_order_metrics")

spark.sql(f"""
    MERGE INTO {args.table} AS target
    USING staged_daily_order_metrics AS source
    ON target.metric_date = source.metric_date
       AND target.country = source.country
       AND target.channel = source.channel
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

verified = (
    spark.table(args.table)
    .filter(F.col("metric_date") == F.lit(metric_date).cast("date"))
    .agg(
        F.count(F.lit(1)).alias("rows"),
        F.coalesce(F.sum("paid_amount_cents"), F.lit(0)).alias("paid_amount_cents"),
        F.coalesce(F.sum("orders_paid"), F.lit(0)).alias("orders_paid"),
    )
    .collect()[0]
)
print(
    f"[orders-gold] merged={metrics_count} rows_for_date={verified['rows']} "
    f"orders_paid={verified['orders_paid']} paid_amount_cents={verified['paid_amount_cents']}",
    flush=True,
)
```

- **`ensure_gold_table`**：`CREATE NAMESPACE IF NOT EXISTS <catalog>.gold` + `CREATE TABLE IF NOT EXISTS ... USING iceberg PARTITIONED BY (metric_date) TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet', 'write.parquet.compression-codec'='zstd')`；表不存在时自动建，存在时不动（演进 schema 需单独 `ALTER TABLE`，见 §13.8）。
- **MERGE 幂等**：匹配键是完整维度组合 `(metric_date, country, channel)`；`WHEN MATCHED THEN UPDATE SET *` 覆盖所有指标列（含 `updated_at`），`WHEN NOT MATCHED THEN INSERT *` 补新维度。同一日期重复运行：第一次插入 15 行，第二次按 15 行匹配更新，行数不变、指标值一致，只有 `updated_at` 更新——这就是“可重跑、可回刷、幂等”。
- **读回校验**：MERGE 之后立刻从目标表按 `metric_date` 聚合行数、支付金额、支付订单数并与本次 `merged` 行数一起打印。这是“写完就验证”的工程习惯：MERGE 若因 catalog 权限、分区元数据异常静默失败，日志与退出码会暴露（Spark SQL 错误会直接抛异常）。
- **表结构**（`ensure_gold_table` 中的 DDL）：

| 列 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| `metric_date` | DATE | NOT NULL，分区列 | UTC 自然日 |
| `country` | STRING | NOT NULL | US/DE/GB/JP/SG 或 `unknown` |
| `channel` | STRING | NOT NULL | web/app/marketplace 或 `unknown` |
| `orders_created` | BIGINT | NOT NULL | 当日创建的去重订单数 |
| `orders_paid` | BIGINT | NOT NULL | 当日支付的去重订单数 |
| `orders_cancelled` | BIGINT | NOT NULL | 当日取消的去重订单数 |
| `orders_refunded` | BIGINT | NOT NULL | 当日退款的去重订单数 |
| `orders_delivered` | BIGINT | NOT NULL | 当日签收的去重订单数 |
| `paid_amount_cents` | BIGINT | NOT NULL | 当日支付金额（分） |
| `refund_amount_cents` | BIGINT | NOT NULL | 当日退款金额（分） |
| `unique_buyers` | BIGINT | NOT NULL | 当日有支付行为的去重买家数 |
| `updated_at` | TIMESTAMP | NOT NULL | 最近一次计算时间 |

> 口径提示：所有指标都按**事件发生日**（`ts` 所在 UTC 日）归属，例如 23:59 下单、次日 00:01 支付的订单，`orders_created` 落在第 1 天、`orders_paid` 落在第 2 天。与 ClickHouse 看板“最近 5 分钟/1 小时滑动窗口”的口径不同，跨层对账时必须统一按日与时间窗（§9.6）。

### 6.3 运行日志与预期输出（示意）

`gcloud workflows run` 成功后，Dataproc batch driver 日志中会出现：

```text
[orders-gold] source=lakehouse.silver.events date=2026-12-20 events=6060123
[orders-gold] merged=15 rows_for_date=15 orders_paid=1960042 paid_amount_cents=26688014520
```

（数值为示意；`merged` 等于当日出现的 `country × channel` 组合数，正常情况下 ≤ 15。）

查询 gold 表（临时分析可用 Spark/Trino/ClickHouse 的 Iceberg 外部表等，本仓库未预置 SQL 客户端）：

```sql
SELECT metric_date, country, channel, orders_created, orders_paid, orders_delivered,
       orders_refunded, orders_cancelled, round(paid_amount_cents/100.0, 2) AS paid_usd,
       round(refund_amount_cents/100.0, 2) AS refund_usd, unique_buyers, updated_at
FROM lakehouse.gold.daily_order_metrics
WHERE metric_date = DATE '2026-12-20'
ORDER BY paid_usd DESC;
```

### 6.4 回刷、重跑与 `--allow-empty` 行为

| 场景 | 操作 | 行为 |
| --- | --- | --- |
| 重跑当天 | `make gold-run`（默认 `GOLD_DATE` = UTC 当天） | 同维度键 UPDATE，行数不变，`updated_at` 刷新 |
| 回刷历史某天 | `make gold-run GOLD_DATE=2026-12-18` | 按 `--date` 过滤 silver 该 UTC 日，MERGE 到对应 `metric_date` 分区 |
| 批量回刷区间（扩展） | 循环调用 `make gold-run GOLD_DATE=...`，或扩展 Makefile 支持区间 | 每次一个 Dataproc batch（启动约 30–60 s），按天并行度受配额约束 |
| 当天 silent 无数据 | 默认失败（退出码非 0，Workflow 失败） | 排查 silver 是否已有当天数据（见 §6.5 依赖顺序）或上游 |
| 确知无订单 | 手动 `gcloud workflows run ...` 并在 `batch_args` 中加 `--allow-empty` | 不报错；空 source 的 MERGE 不改变 gold；读回输出 `merged=0 ...` |
| 上游补数后重算 | 先跑 `make batch-run` 把新 bronze 合并进 silver，再 `make gold-run GOLD_DATE=...` | 幂等覆盖 |

### 6.5 与 `bronze_to_iceberg.py`、`iceberg_maintenance.py` 的关系

```mermaid
flowchart LR
    PS["Pub/Sub 订单事件"] --> DF["Dataflow"]
    DF -->|"60s 窗口 Zstd Parquet"| BZ["gs://bucket/bronze/events"]
    BZ -->|"每日 02:15 UTC (Scheduler→Workflows)<br/>或 make batch-run<br/>lookback 24h, 批内 event_id 去重, MERGE"| SV["lakehouse.silver.events<br/>Iceberg, days(ts) 分区"]
    SV -->|"make gold-run (按 UTC 日)<br/>event_id 去重, 条件聚合, MERGE"| GD["lakehouse.gold.daily_order_metrics<br/>Iceberg, metric_date 分区"]
    SV -->|"每周日 03:00 UTC<br/>rewrite_data_files + expire_snapshots"| MT["维护: 小文件合并 128MB, 快照保留 7d/5个"]
    GD -.->|"扩展: 纳入维护"| MT
    BZ -.->|"灾备回灌/重算<br/>调大 --lookback-hours"| SV
```

| 维度 | `bronze_to_iceberg.py` | `iceberg_maintenance.py` | `orders_gold.py` |
| --- | --- | --- | --- |
| 触发 | Scheduler 每日 02:15 UTC → Workflows；或 `make batch-run` | Scheduler 每周日 03:00 UTC；或 `make maintenance-run` | 手动 `make gold-run`（可扩展为定时，见 §13） |
| 输入 | GCS bronze 最近 `--lookback-hours`（默认 24）修改的 Parquet | 无数据输入（对表执行存储过程） | Iceberg `lakehouse.silver.events` 的指定 UTC 日 |
| 输出 | `lakehouse.silver.events`（`MERGE` on `event_id`, `source.ts >= target.ts`） | 合并小文件 + 过期快照（`--retain-days=7`、`--retain-last-snapshots=5`） | `lakehouse.gold.daily_order_metrics`（`MERGE` on 维度键） |
| 幂等性 | 重跑安全（MERGE 条件保护） | 存储过程幂等 | 重跑安全（UPDATE 覆盖） |
| 质量门禁 | 无文件则直接返回成功 | 无 | 空输入默认失败 |
| 依赖关系 | 依赖 Dataflow 已写 bronze 文件 | 依赖表存在 | **依赖 silver 已包含当天数据** |

> **重要运行顺序**：`orders_gold.py` 只读 silver，不读 bronze。执行 `make e2e-produce` 之后，bronze 文件要等 60 s 窗口关闭才会落盘，且必须再运行一次 `make batch-run`（或等次日 02:15 的定时批处理）把 bronze 合并进 silver，之后 `make gold-run` 才能看到当天订单；否则会按设计触发“空输入质量门禁”而失败。`make e2e-run` 已按正确顺序串联：`e2e-schema → publish-example → e2e-produce → e2e-verify --wait → sleep BATCH_FLUSH_WAIT(90s) → batch-run → gold-run → e2e-verify（SKIP_FRESHNESS=1）`；手动分步执行时请按 §7.4 在 `batch-run` 前等待约 90 s 让 bronze 窗口落盘。

---

## 7. 端到端运行手册（实战）

本章假设你有一个**干净的 GCP 项目**（尚未创建任何资源）。按顺序执行即可完成：基础设施 → 平台初始化 → ClickHouse → 流式作业 → 订单建模 → 事件生产 → 校验 → 离线 Gold → 维护。所有“预期输出”均为**示意示例**（项目 ID、IP、时间戳、数字会不同），用来说明“成功时大概长什么样、该看什么”。

### 7.1 前置检查

| 工具 | 版本 / 状态 | 校验命令 |
| --- | --- | --- |
| gcloud | 已 `gcloud auth login` 且 `gcloud auth application-default login`；可创建 BigLake catalog（建议 `gcloud components update`） | `gcloud config get-value project` |
| Terraform | ≥ 1.6（CI 使用 1.14.3） | `terraform version` |
| Helm | v3 | `helm version` |
| kubectl | 可访问 GKE 控制面 | `kubectl version --client` |
| Python | 3.12；已安装 `pipelines/streaming/requirements.txt` 与 `examples/orders-realtime/producer/requirements.txt` | `python -c "import apache_beam, clickhouse_connect, google.cloud.pubsub_v1"` |
| 权限 | 项目 Owner 或等价（创建 VPC/GKE/GCS/Pub/Sub/SA/Workflow/Secret 等） | — |

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET=${PROJECT_ID}-lakehouse-${ENVIRONMENT}
python -m pip install -r pipelines/streaming/requirements.txt
python -m pip install -r examples/orders-realtime/producer/requirements.txt
```

### 7.2 全流程顺序

```mermaid
sequenceDiagram
    autonumber
    participant U as 运维（本机）
    participant TF as Terraform
    participant SH as scripts/bootstrap.sh
    participant GKE as GKE / Helm / ClickHouse
    participant DF as Dataflow
    participant PR as Producer
    participant WF as Workflows / Dataproc
    participant CH as ClickHouse(reader)

    U->>TF: make tf-apply（VPC, GKE, GCS, Pub/Sub, IAM, Secret, Workflow, Scheduler, 告警）
    U->>SH: make bootstrap（BigLake catalog + 双密码版本 + 批处理代码上 GCS）
    U->>GKE: make pin-images → make helm-install（同步 K8s Secret + 部署 ClickHouse, 等 15m 内就绪）
    U->>CH: make ddl（sql/clickhouse/001_init.sql, ON CLUSTER lakehouse）
    U->>DF: make stream-deploy（提交 lakehouse-dev-stream-ingest）
    U->>CH: make e2e-schema（001_orders_schema.sql: orders/order_paid + 两个 MV）
    U->>U: make publish-example（orders_gold.py → gs://bucket/pipelines/）
    U->>PR: make e2e-produce（默认 1000 单 / 500 单每秒）
    PR->>DF: Pub/Sub 订单生命周期事件
    DF->>CH: 4s 窗口批量写入 events → 触发 MV → orders / order_paid
    U->>CH: make e2e-verify E2E_ARGS="--wait"（reader 只读校验 + 不变量）
    U->>WF: make batch-run（bronze → silver, 等待完成）
    U->>WF: make gold-run（silver 当天 → gold）
    U->>CH: make e2e-verify（再次确认新鲜度/不变量）
    U->>WF: make maintenance-run（rewrite_data_files + expire_snapshots）
```

### 7.3 步骤 1：底座部署

```bash
# 1) 基础设施（约 10–15 分钟；GKE 集群与节点池创建最慢）
make tf-apply
```

预期（示意）：Terraform 输出若干 output（VPC 名、bucket、topic、subscription、workflow 名等），无 error。要点：`tf-apply` 会启用 `infra/main.tf` 列出的全部 API。

```bash
# 2) 平台初始化：BigLake Iceberg REST catalog、ClickHouse 读写密码版本、批处理代码
make bootstrap
```

预期（示意）：

```text
==> [1/4] BigLake Iceberg REST catalog: lakehouse
==> ClickHouse credential secret: lakehouse-dev-clickhouse-password
    generated a new random password version
==> ClickHouse credential secret: lakehouse-dev-clickhouse-reader-password
    generated a new random password version
==> [3/4] Publish batch pipelines to gs://PROJECT_ID-lakehouse-dev/pipelines/
==> [4/4] Done. Next: make pin-images (once) && make helm-install && make ddl
```

> 若 `gcloud biglake iceberg catalogs create` 子命令不存在或参数变更，请先 `gcloud components update`；脚本对“catalog 已存在”是幂等的。根 README 的“已知限制”也提示：首次部署需按实际项目验证 catalog 创建命令与 Iceberg 存储过程支持情况。

```bash
# 3) 锁定镜像 digest（需外网访问 Docker Hub）——必须执行后再上线
make pin-images
python scripts/check-images.py charts/clickhouse/values.yaml

# 4) 部署 ClickHouse（自动同步密码 Secret 到 K8s；等待就绪最长 15 分钟）
make helm-install
kubectl -n lakehouse get pods -o wide     # clickhouse-server-0、clickhouse-keeper-0 均 Running/Ready

# 5) 初始化通用事件表
make ddl
```

预期（示意）：

```text
0 digest(s) updated in charts/clickhouse/values.yaml   # 或 pinned clickhouse/clickhouse-server:26.3 -> sha256:...
image checks passed
NAME: clickhouse
LAST DEPLOYED: ...
STATUS: deployed
```

```bash
# 6) 提交 Dataflow 流式作业（本地需能 import apache_beam）
make stream-deploy
gcloud dataflow jobs list --region="$REGION" --status=active
```

预期（示意）：`stream-deploy` 输出 Dataflow 作业 ID 与 Stage 链接；`jobs list` 中 `lakehouse-dev-stream-ingest` 状态 `Running`。提交后 worker 冷启动需要 1–3 分钟，期间订阅积压会短暂上升属正常。

```bash
# 7) 冒烟（可选，验证通用链路而非订单链路）
make smoke
```

### 7.4 步骤 2：订单实例端到端

```bash
# 1) 创建订单实时表与物化视图（ON CLUSTER lakehouse）
make e2e-schema

# 2) 发布 Gold 作业脚本到 GCS
make publish-example

# 3) 发布订单生命周期事件（默认 E2E_ORDERS=1000, E2E_RATE=500 单/秒）
make e2e-produce
```

`make e2e-produce` 预期输出（示意，最后一行为 JSON 摘要，stdout 打印）：

```text
{"level":"INFO","logger":"orders-producer","msg":"starting run_id=20261220010101 topic=projects/PROJECT_ID/topics/lakehouse-dev-events-raw orders=1000 rate=500.0 refund_rate=0.05 cancel_rate=0.02 seed=None"}
{"level":"INFO","logger":"orders-producer","msg":"waiting for in-flight publishes, run_id=20261220010101"}
{"run_id": "20261220010101", "orders": 1000, "events_ok": 3028, "events_failed": 0, "events_by_type": {"order_created": 1000, "order_paid": 978, "shipment_delivered": 978, "order_cancelled": 22, "order_refunded": 49}, "duration_seconds": 2.118, "orders_per_second": 472.1}
```

（退出码为 0 表示 `events_failed == 0`；`events_ok` 由随机取消/退款比例决定，约 3000–3050。）

```bash
# 4) 等待并校验实时链路（只读账号 reader）
make e2e-verify E2E_ARGS="--wait"
```

预期输出（示意）：

```text
==> [1/5] 检查 ClickHouse 表是否存在
==> [2/5] 等待订单生命周期完成（目标订单数=1000，超时=180s）
    orders=1000 terminal_orders=998 / 1000
    orders=1000 terminal_orders=1000 / 1000
==> [3/5] 校验订单状态与数据量
    orders=1000 paid_events=978 gmv_usd=132914
==> [4/5] 校验新鲜度与数据质量不变量
    freshness_lag_seconds=3
==> [5/5] 汇总
    状态分布：
      delivered  929  123456.78
      refunded   49   6861.23
      cancelled  22   2831.02
    实时 GMV（最近 5 分钟，按国家）：
      US  ... 
      DE  ...
==> E2E VERIFY PASSED
```

```bash
# 5) 把 bronze 合并进 Iceberg silver（必须先做，gold 才能读到当天数据）
#    建议在生产后等待 1–2 分钟让 60s 窗口的 bronze 文件落盘
sleep 90
make batch-run
gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" --limit=3

# 6) 运行 Gold 每日经营指标（默认 UTC 当天；历史回刷用 GOLD_DATE=YYYY-MM-DD）
make gold-run
```

`make gold-run` 预期（示意，最终 gcloud 返回 workflow 执行结果；batch driver 日志可用 `gcloud dataproc batches describe` 或 Cloud Logging 查看）：

```text
[orders-gold] source=lakehouse.silver.events date=2026-12-20 events=3031
[orders-gold] merged=10 rows_for_date=10 orders_paid=978 paid_amount_cents=13291444
```

```bash
# 7) 再次校验（此时数据已稳定；若距离事件生产已超过 120s，可设 SKIP_FRESHNESS=1 跳过新鲜度检查，
#    或重新 make e2e-produce 后再校验）
SKIP_FRESHNESS=1 make e2e-verify

# 8) Iceberg 维护（合并小文件 + 过期快照）
make maintenance-run
```

一键串联（已内置等待 bronze 落盘、`batch-run` 与 Gold 运行，适合首次演练）：

```bash
make e2e-run                 # e2e-schema → publish-example → e2e-produce → e2e-verify --wait → sleep 90 → batch-run → gold-run → e2e-verify(SKIP_FRESHNESS=1)
E2E_ORDERS=5000 E2E_RATE=1000 make e2e-run   # 调整单量与速率
BATCH_FLUSH_WAIT=120 make e2e-run            # 网络/Dataflow 较慢时增加等待 bronze 落盘的时间
GOLD_DATE=2026-12-18 make gold-run          # 回刷历史日期
```

### 7.5 观察指标与日志

```bash
# Dataflow 作业列表与详情（System Lag / Backlog / worker 数）
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs describe <JOB_ID> --region="$REGION" --full

# 订阅积压（未确认消息数）
gcloud pubsub subscriptions describe "lakehouse-${ENVIRONMENT}-events-stream" --project "$PROJECT_ID"
gcloud monitoring time-series list \
  --project "$PROJECT_ID" \
  --filter='metric.type="pubsub.googleapis.com/subscription/num_undelivered_messages" AND resource.labels.subscription_id="lakehouse-dev-events-stream"' \
  --interval-start-time="$(date -u -d '-15 minutes' +%Y-%m-%dT%H:%M:%SZ)" 2>/dev/null || echo "请按本机 date 语法调整时间参数或在控制台查看"

# ClickHouse 指标（GKE PodMonitoring 抓取 9363 /metrics，GMP 查询；或用 kubectl 直接看）
kubectl -n lakehouse get podmonitoring clickhouse-server 2>/dev/null || echo "dev 默认 values 未开启 PodMonitoring（生产 overlay 开启）"
kubectl -n lakehouse port-forward svc/clickhouse 9363:9363 >/dev/null 2>&1 &
curl -s http://127.0.0.1:9363/metrics | grep -E 'FailedInsertQuery|MaxPartCountForPartition|ReplicasMaxAbsoluteDelay' | head

# 日志
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse"' --limit=50
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=5
```

> 注：以上 `gcloud monitoring time-series list` 与 `kubectl port-forward` 是**通用操作**（仓库脚本未封装）；时间参数在 Linux/macOS 上分别用 `date -u -d '-15 minutes'` / `date -u -v-15M` 的写法不同，也可直接在 Cloud Console 的 Metrics Explorer 选择指标。

### 7.6 使用只读账号手工查询

```bash
export CH_READER_PW="$(gcloud secrets versions access latest \
  --secret lakehouse-${ENVIRONMENT}-clickhouse-reader-password --project "$PROJECT_ID")"

kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client \
  --user reader --password "$CH_READER_PW" --format PrettyCompact --query "
SELECT status, count() AS orders, round(sum(amount_cents)/100.0, 2) AS amount_usd
FROM lakehouse.orders FINAL GROUP BY status ORDER BY orders DESC"
```

验证读写分离：用 `reader` 账号执行 `INSERT` 或 `CREATE` 会被只读 profile 拒绝（`readonly=1`）；生产与日常分析都应只用 `reader`，`lakehouse` 写入账号仅限 Dataflow 与运维 DDL。

### 7.7 Makefile 目标与可覆盖变量速查

| 目标 | 作用 | 依赖 / 备注 |
| --- | --- | --- |
| `make tf-init` / `tf-plan` / `tf-apply` / `tf-destroy` | Terraform 生命周期 | `tf-destroy` 不会删数据桶（`force_destroy=false`） |
| `make bootstrap` | 建 BigLake catalog、生成双密码版本、发布批处理脚本 | 幂等 |
| `make kubeconfig` | 获取 GKE 凭据 | — |
| `make secrets` | 从 Secret Manager 同步 `clickhouse-credentials` 到 K8s | 依赖 `kubeconfig` |
| `make pin-images` | 解析镜像 digest 写回 `charts/clickhouse/values.yaml` | 需外网 |
| `make helm-install` | `helm upgrade --install clickhouse ... --wait --timeout 15m` | 依赖 `secrets`；生产加 `VALUES_FILE=charts/clickhouse/values-prod.yaml` |
| `make ddl` | 执行 `sql/clickhouse/001_init.sql` | 依赖 `kubeconfig`；`ON CLUSTER` |
| `make publish-batch` | 发布 `bronze_to_iceberg.py`、`iceberg_maintenance.py` 到 GCS | — |
| `make stream-deploy` | 提交 Dataflow 流式作业 | 本地需可 `import apache_beam` |
| `make stream-update` | 同名作业 `--update` 原地更新 | 兼容变更 |
| `make batch-run` | 手动触发每日批处理 workflow（bronze → Iceberg） | 幂等 |
| `make maintenance-run` | 手动触发维护 workflow（合并小文件 + 过期快照） | — |
| `make publish-example` | 发布 `orders_gold.py` 到 `gs://<bucket>/pipelines/` | — |
| `make e2e-schema` | 执行 `examples/orders-realtime/sql/001_orders_schema.sql` | 依赖 `kubeconfig` |
| `make e2e-produce` | 运行生产级 Producer | 需要 `google-cloud-pubsub` |
| `make gold-run` | 运行 Gold 作业（`GOLD_WORKFLOW_DATA`） | 依赖 silver 当天数据 |
| `make e2e-verify` | 只读账号校验 | 支持 `E2E_ARGS="--wait"`；`SKIP_FRESHNESS=1` 可跳过新鲜度检查 |
| `make e2e-run` | 一键串联：`e2e-schema publish-example` + 生产 + 校验（`--wait`）+ 等待落盘 + `batch-run` + `gold-run` + 复验（`SKIP_FRESHNESS=1`） | 等待时长可用 `BATCH_FLUSH_WAIT` 调整（默认 90s） |
| `make smoke` | 发一条测试事件到 topic | — |
| `make test` / `make lint` / `make cve` | 单测 / 静态检查 / 依赖 CVE 门禁 | — |

可覆盖变量（命令行 `VAR=value`，均定义在 [Makefile](../../../Makefile) 顶部或 E2E 段）：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PROJECT_ID` | `gcloud config get-value project` | GCP 项目 |
| `REGION` / `ZONE` / `ENVIRONMENT` | `asia-east1` / `asia-east1-a` / `dev` | 区域、可用区、环境名（影响所有资源命名） |
| `BUCKET` | `<project>-lakehouse-<env>` | 数据桶与 GCS 前缀根 |
| `NAMESPACE` / `RELEASE` | `lakehouse` / `clickhouse` | ClickHouse 所在命名空间与 Helm release 名 |
| `CATALOG_ID` | `lakehouse` | BigLake catalog / Iceberg catalog 名 |
| `VALUES_FILE` | 空（用默认 values） | 生产传 `charts/clickhouse/values-prod.yaml` |
| `STREAM_JOB_NAME` / `STREAM_MAX_WORKERS` / `STREAM_WORKER_MACHINE_TYPE` / `STREAM_DISK_GB` | `lakehouse-<env>-stream-ingest` / `2` / `n1-standard-2` / `30` | Dataflow 作业与资源 |
| `GOLD_DATE` | UTC 当天（`date -u +%F`） | Gold 目标日期 |
| `E2E_ORDERS` | `1000` | 生产订单数 |
| `E2E_RATE` | `500` | 每秒订单数 |
| `E2E_ARGS` | 空 | 传给 `verify_e2e.sh` 的额外参数（`--wait`） |
| `BATCH_FLUSH_WAIT` | `90` | `e2e-run` 在 `batch-run` 前等待 Dataflow 60s 窗口落盘 bronze 的秒数 |

### 7.8 常见问题排查

| 现象 | 可能原因 | 排查 / 处理 |
| --- | --- | --- |
| `e2e-schema` 报错“table already exists”或超时 | DDL 已执行过（`IF NOT EXISTS` 本身幂等）；或 ClickHouse Pod 未就绪 / Keeper 无多数派 | `kubectl -n lakehouse get pods`；确认 Keeper Ready；见 [docs/operations.md](../../../docs/operations.md) §7.2 |
| `e2e-verify` 提示“需要先执行 make ddl 与 make e2e-schema” | `lakehouse.events/orders/order_paid` 数量少于 3 | 依次执行 `make ddl`、`make e2e-schema` |
| `e2e-verify --wait` 超时（终态订单数不足） | Dataflow 作业未运行 / worker 不足 / ClickHouse 写入失败 / Producer 失败 | 查看 `gcloud dataflow jobs list`、worker ERROR 日志、`orders` 行数；参阅 §11 演练 |
| `events_failed > 0`（Producer 退出码 1） | topic 不存在、SA/凭证无权限（本地用 ADC 身份）、`ordering_key` 配额/流控极端阻塞 | 检查 `gcloud pubsub topics list`、ADC 账号是否有 `roles/pubsub.publisher` |
| `e2e-verify` 第 4 步 “freshness_lag_seconds > 120” | 生产后超过 2 分钟才校验（无新事件），或 Dataflow 停止、ClickHouse 不可写 | 重新 `make e2e-produce` 后立即校验；只是长时间空闲后复验可设 `SKIP_FRESHNESS=1`；若仍失败，按运维手册 §7.2/§7.3 排查 |
| `gold-run` 失败：“no order metrics for ... in lakehouse.silver.events” | silver 尚未包含当天数据（未跑 `batch-run`，或 bronze 窗口尚未落盘） | `sleep 90 && make batch-run` 后重试；确认 `gcloud storage ls gs://$BUCKET/bronze/events/ | tail` 有新文件 |
| `gold-run` 失败：“--table 必须是 `<catalog>.<namespace>.<table>`”或 catalog 不一致 | 手动构造 `gcloud workflows run` 参数时 `--table` 与 `--catalog` 前缀不一致（`Makefile` 已用 `$(CATALOG_ID)` 保持两者一致） | 手动提交时保证 `--table=$(CATALOG_ID).gold.daily_order_metrics` 与 `--catalog=$(CATALOG_ID)` 同前缀 |
| Dataflow 作业 `ClickHouseWriter` 连接失败 | `CLICKHOUSE_HOST` 为空（ILB IP 未分配）、ILB 与 worker 不同 VPC、密码 Secret 不可读 | `kubectl -n lakehouse get svc clickhouse` 取 IP；核对 `lakehouse-streaming` 的 `secretAccessor`；运维手册 §7.3 |
| `helm-install` 超时 | ClickHouse 节点池不足（节点被污点挡住）、PVC 未绑定、探针失败（密码 Secret 不一致） | `kubectl -n lakehouse describe pod`、`get pvc`、`logs -c clickhouse`；生产保证 `clickhouse_min_nodes ≥ 2` |

---

## 8. 生产部署形态（GKE 持续流量 Producer）

开发/演练用 `make e2e-produce` 在本地一次性发 1000 单；生产形态则由 GKE 上的 `orders-producer` Deployment 持续产生流量（或由真实业务系统替代）。本节说明从镜像构建到上线与演进的完整步骤。

### 8.1 构建、推送与供应链治理

`examples/orders-realtime/producer/Dockerfile`：

```dockerfile
# 生产环境请把基础镜像固定到 digest，例如：
#   FROM python:3.12-slim-bookworm@sha256:<digest>
FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin producer
COPY --chown=10001:10001 order_event_producer.py ./
USER 10001

ENTRYPOINT ["python", "/app/order_event_producer.py"]
```

要点与加固建议：

| 项 | 现状 | 生产要求 |
| --- | --- | --- |
| 基础镜像 | `python:3.12-slim-bookworm`（tag） | 固定到 digest：`python:3.12-slim-bookworm@sha256:...`；用 Renovate/Dependabot 或人工更新 digest |
| 依赖 | `requirements.txt` 仅 `google-cloud-pubsub==2.44.1`（精确版本） | 建议 `pip-compile --generate-hashes` 生成带哈希锁文件并 `pip install --require-hashes` |
| 运行用户 | `uid/gid 10001`，无 home、nologin | 与 Pod `runAsUser: 10001`、`runAsGroup: 10001` 对齐，非 root |
| 入口 | `ENTRYPOINT ["python", "/app/order_event_producer.py"]` | 镜像内不含 shell 工具（slim 基础镜像），减少攻击面；`readOnlyRootFilesystem` 下只写 `/tmp` |
| 仓库 | Artifact Registry `asia-east1-docker.pkg.dev/<project>/lakehouse`（由 Terraform 创建） | 推送即触发 Artifact Analysis 自动扫描；上线前确认无高危/严重漏洞 |
| Digest 锁定 | manifest 中 `image: ...:1.0.0` 是 tag 占位符 | 生产改为 `@sha256:<digest>`（`gcloud artifacts docker images describe ... --format=json` 查看 digest），并记录到发布单 |
| 签名/准入（可选） | `enable_binary_authorization=false` | 配置证明后开启 `enable_binary_authorization=true`（[infra/variables.tf](../../../infra/variables.tf)、[infra/gke.tf](../../../infra/gke.tf)） |

构建与推送（与 [examples/orders-realtime/README.md](../../../examples/orders-realtime/README.md) 的命令一致）：

```bash
PROJECT_ID=$(gcloud config get-value project)
REGION=asia-east1
REPO="${REGION}-docker.pkg.dev/${PROJECT_ID}/lakehouse"

# 仓库已由 Terraform 创建（gcloud artifacts repositories create 为幂等兜底）
gcloud artifacts repositories create lakehouse --repository-format=docker \
  --location="$REGION" --project="$PROJECT_ID" 2>/dev/null || true
gcloud auth configure-docker "${REGION}-docker.pkg.dev"

docker build -t "${REPO}/orders-producer:1.0.0" examples/orders-realtime/producer
docker push "${REPO}/orders-producer:1.0.0"

# 查看 digest 与漏洞扫描结果
gcloud artifacts docker images describe "${REPO}/orders-producer:1.0.0" \
  --project="$PROJECT_ID" --format='value(image_summary.digest)'
gcloud artifacts docker images scan "${REPO}/orders-producer:1.0.0" \
  --location="$REGION" --project="$PROJECT_ID" --format=json | head -n 40
gcloud artifacts docker images list-vulnerabilities \
  "${REPO}/orders-producer@sha256:<digest>" --location="$REGION" --format=json
```

### 8.2 GSA 与 Workload Identity

Producer 只需要 `roles/pubsub.publisher`，**不需要任何静态密钥**；Pod 通过 KSA 注解以 GSA 身份访问 Pub/Sub。

```bash
# 1) 创建 GSA
gcloud iam service-accounts create orders-producer --project="$PROJECT_ID"

# 2) 只授予发布权限
gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:orders-producer@${PROJECT_ID}.iam.gserviceaccount.com" \
  --role="roles/pubsub.publisher"

# 3) 绑定 KSA lakehouse/orders-producer → GSA
gcloud iam service-accounts add-iam-policy-binding \
  "orders-producer@${PROJECT_ID}.iam.gserviceaccount.com" \
  --role="roles/iam.workloadIdentityUser" \
  --member="serviceAccount:${PROJECT_ID}.svc.id.goog[lakehouse/orders-producer]"
```

> 说明：这一步是**手工操作**，`infra/iam.tf` 没有为 `orders-producer` 预置资源（Terraform 只管理 6 个平台 SA）。如需纳入 IaC，可把上述三条写进 `infra/iam.tf`（扩展项）。绑定生效需要 GKE 开启 Workload Identity（集群已配置 `workload_identity_config`，节点池 `GKE_METADATA`，见 [infra/gke.tf](../../../infra/gke.tf)）。

### 8.3 `k8s/producer-deployment.yaml` 解析与替换点

| 资源 / 字段 | 当前值 | 上线前必须处理 |
| --- | --- | --- |
| `ServiceAccount` `lakehouse/orders-producer` | 注解 `iam.gke.io/gcp-service-account: orders-producer@PROJECT_ID.iam.gserviceaccount.com` | 把 `PROJECT_ID` 替换为实际项目 ID |
| `Deployment` `replicas` | `2` | 按流量调整（见 §8.4） |
| `deployment.spec.template.spec.serviceAccountName` | `orders-producer` | 保持与 KSA 名一致（WI 绑定依赖 `namespace/ksa`） |
| `terminationGracePeriodSeconds` | `60` | 与 Producer 优雅退出（等待 in-flight 最长 120 s/个 future 但通常毫秒级）匹配；极端背压下建议 90–120 |
| 容器 `image` | `asia-east1-docker.pkg.dev/PROJECT_ID/lakehouse/orders-producer:1.0.0` | 替换 `PROJECT_ID`；生产固定 digest |
| 容器 `args` | `--project=$(PROJECT_ID) --topic=$(TOPIC) --orders=0 --rate=$(ORDERS_PER_SECOND) --refund-rate=0.05 --cancel-rate=0.02` | K8s 会用容器 `env` 中的同名变量展开 `$(...)`；不要删这两个 env |
| `env` | `PROJECT_ID=PROJECT_ID`（占位）、`TOPIC=lakehouse-prod-events-raw`、`ORDERS_PER_SECOND=100` | 替换 `PROJECT_ID`；确认 `TOPIC` 与目标环境一致（生产为 `lakehouse-prod-events-raw`，dev 需改为 `lakehouse-dev-events-raw`） |
| `resources` | requests `250m/256Mi`，limits `1 CPU/512Mi` | 100 单/s ≈ 303 events/s，内存指纹很小；按 `events_failed`、CPU 使用率调整 |
| `securityContext`（Pod） | `runAsNonRoot: true`、`runAsUser/Group: 10001`、`seccompProfile: RuntimeDefault` | 保持；与镜像内 `producer` 用户一致 |
| `securityContext`（容器） | `allowPrivilegeEscalation: false`、`readOnlyRootFilesystem: true`、`capabilities.drop: ["ALL"]` | 保持 |
| `volumeMounts` / `volumes` | `/tmp` emptyDir | Python 运行时/tempfile 用途；保持 |
| 无 `livenessProbe` / `readinessProbe` | — | 该进程无 HTTP 端口；可用 `exec` 探针（如 `pgrep -f order_event_producer`）作为扩展，注意 slim 镜像内可能没有 `pgrep` |
| 网络策略 | 未配置 | 集群已启用 Dataplane V2；可补充 NetworkPolicy 只允许出站到 `pubsub.googleapis.com`（Google API 私有网段）与 DNS（扩展项） |

```bash
# 替换占位符并应用（示例：sed 仅作示意，生产建议用 Kustomize/Helm 渲染）
sed -e "s/PROJECT_ID/${PROJECT_ID}/g" \
    -e "s|lakehouse-prod-events-raw|lakehouse-${ENVIRONMENT}-events-raw|g" \
    examples/orders-realtime/k8s/producer-deployment.yaml > /tmp/orders-producer.yaml
# 并将 image 改为固定 digest 后再 apply：
#   image: asia-east1-docker.pkg.dev/<project>/lakehouse/orders-producer@sha256:<digest>
kubectl apply -f /tmp/orders-producer.yaml
kubectl -n lakehouse rollout status deployment/orders-producer --timeout=120s
kubectl -n lakehouse get pods -l app.kubernetes.io/name=orders-producer -o wide
```

> 提示：直接把 `examples/orders-realtime/k8s/producer-deployment.yaml` 提交到 Git 时保留占位符即可（它也是文档的一部分）；实际部署用渲染后的副本，避免把真实项目 ID 与口令带进示例文件。

### 8.4 规格、HPA、PDB 与反亲和考量

| 项 | 现状（manifest） | 生产建议 | 原因 |
| --- | --- | --- | --- |
| 副本数 | 2 | 2–3（无状态） | 2 副本已能容忍单 Pod 驱逐；每副本 100 单/s，2 副本 = 200 单/s ≈ 606 events/s ≈ 峰值 1,060 events/s 的 57%，可按业务需要上调 |
| HPA | 无 | 可选：基于 CPU（如平均 >60%）或自定义指标 | Producer 是速率限制的（`--rate` 固定），CPU 不随流量线性增长；实际吞吐由 `ORDERS_PER_SECOND` 决定，HPA 需配合 `--rate` 或改用队列深度指标，否则扩容只增加副本、每副本仍按固定速率发 |
| PDB | 无 | 建议 `minAvailable: 1`（或若允许短暂降载可不设） | 防止节点维护同时驱逐全部副本；生产者可以短暂降载，不是强一致组件 |
| 反亲和 / 拓扑分布 | 无 | 建议 `topologySpreadConstraints`（`topologyKey: kubernetes.io/hostname`, `maxSkew: 1`, `whenUnsatisfiable: ScheduleAnyway`） | 通用节点池自动扩缩（默认 1–3 节点），应尽量把 2 副本分散到不同节点 |
| `priorityClassName` | 无 | 可选高优先级类 | 避免与批任务/其他负载抢占时被先驱逐 |
| 更新策略 | 默认 RollingUpdate（25%/25%） | 保持；`revisionHistoryLimit: 3` 已在 manifest 中 | 配合优雅退出实现零失败发布 |
| 运行模式 | `--orders=0`（持续）+ `--rate=100`/Pod | 用 `ORDERS_PER_SECOND` 环境变量调节；大促前上调并观察 CPU 与 `events_failed` | 持续模式的 `pending` 队列与 `BLOCK` 流控会自动背压，但 `--rate` 过高会导致 `duration` 内累计积压 |
| 校验（可选） | 无探针 | 可加 `startupProbe`（exec `python -c "import os; os.kill(1, 0)"`）等轻量方式 | 避免把“无 HTTP 端口”误判为不健康 |

### 8.5 优雅发布与滚动更新

```mermaid
sequenceDiagram
    autonumber
    participant OPS as kubectl / CI
    participant K8S as Deployment controller
    participant P1 as orders-producer 旧 Pod
    participant P2 as orders-producer 新 Pod
    participant PS as Pub/Sub topic lakehouse-prod-events-raw

    OPS->>K8S: kubectl set image / apply（新 digest）
    K8S->>P2: 创建新 Pod（KSA → GSA via Workload Identity）
    P2->>PS: 建立 PublisherClient，开始按 rate 发布
    K8S->>P1: 终止旧 Pod：从 Endpoints 摘除并发送 SIGTERM
    P1->>P1: request_stop() 置位 stop_event，停止生成新订单
    P1->>PS: finally 等待所有 pending future（result(timeout=120)）
    Note over P1,PS: 在途消息全部确认后才退出，零失败发布
    P1->>K8S: 进程退出 0，Pod 终止（在 terminationGracePeriodSeconds=60 内）
    K8S-->>OPS: rollout status: deployment "orders-producer" successfully rolled out
```

回滚：`kubectl -n lakehouse rollout undo deployment/orders-producer`（镜像与配置回到上一版本）；因为 Producer 无状态且消息 idempotent，回滚期间不会产生数据问题（重复订单 `order_id` 的 `event_id` 若相同会被下游去重；若想生成不同订单可换 `--run-id`）。

### 8.6 网络与安全态势（Producer 维度）

| 维度 | 现状 | 说明 |
| --- | --- | --- |
| 身份 | Workload Identity（KSA `lakehouse/orders-producer` → GSA `orders-producer`） | 无 JSON key、无静态凭证；Pod 内无 `GOOGLE_APPLICATION_CREDENTIALS` 文件 |
| 权限 | 仅 `roles/pubsub.publisher` | 不能读订阅、不能读 Secret、不能写 GCS；被攻陷的影响面限于“向该 topic 发消息” |
| 镜像拉取 | 节点 SA `lakehouse-nodes` 有 `roles/artifactregistry.reader` | 无需 `imagePullSecrets` |
| 出网 | 私有节点经 Cloud NAT；通用节点池是 Spot | `private_ip_google_access=true` 使访问 Pub/Sub 走 Google 私有路径；NAT 仅用于拉镜像等 |
| 容器安全 | 非 root、只读根文件系统、drop ALL、seccomp RuntimeDefault | 即使进程被利用也难以持久化或提权 |
| 审计 | 发布到 Pub/Sub 的操作可由 Data Access 日志审计（需在项目开启；默认不保证开启） | 生产按合规要求开启 Cloud Audit Logs（[docs/security.md](../../../docs/security.md) §6） |
| 资源隔离 | 通用节点池（Spot） | Producer 可中断重启，未消费数据保留在 Pub/Sub 7 天；对可用性要求高时改为非 Spot 或与 ClickHouse 同池（不推荐，会打破资源隔离） |

---

## 9. 可观测性、告警与数据质量

### 9.1 SLI / SLO 定义与度量来源

```mermaid
flowchart LR
    subgraph SIG["信号源"]
        S1["Pub/Sub<br/>num_undelivered_messages<br/>oldest_unacked_message_age"]
        S2["Dataflow<br/>System Lag / Backlog /<br/>worker 数 / step 错误"]
        S3["ClickHouse GMP<br/>FailedInsertQuery<br/>ReplicasMaxAbsoluteDelay<br/>MaxPartCountForPartition<br/>兼 Query 数"]
        S4["数据层 SQL<br/>新鲜度 / 零金额 / 重复率/<br/>终态计数 / GMV"]
        S5["Dataproc / Workflows<br/>执行状态与时长"]
    end
    subgraph ALERT["告警（infra/monitoring.tf + 扩展）"]
        A1["events DLQ has messages<br/>DLQ 未确认 > 0（立即）"]
        A2["stream subscription backlog high<br/>> stream_backlog_alert_threshold 持续 5m"]
        A3["扩展: 新鲜度 > 60s<br/>扩展: FailedInsertQuery rate > 0<br/>扩展: 工作流失败"]
    end
    subgraph ACTION["动作"]
        R1["docs/operations.md §7.1<br/>DLQ 排查与回放"]
        R2["§7.4 积压处理 / §5.4 扩容"]
        R3["§7.2 ClickHouse 健康<br/>§7.3 Dataflow 故障"]
        R4["verify_e2e.sh / 对账 SQL"]
    end
    S1 --> A1 --> R1
    S1 --> A2 --> R2
    S2 --> A2
    S3 --> A3 --> R3
    S4 --> A3 --> R4
    S5 --> A3 --> R4
```

| SLO | SLI 定义 | 数据源 | 目标 | 告警（现有 / 建议） |
| --- | --- | --- | --- | --- |
| 实时新鲜度 | `dateDiff('second', max(ts), now64(3))`（有流量时） | ClickHouse 查询 / 自定义检查 | P95 ≤ 15 s，P99 ≤ 60 s | 建议：持续 5 分钟 > 60 s |
| 投递完整性 | `1 - (DLQ 消息数 + GCS 死信文件数) / 发布总数` | Pub/Sub 指标 + GCS 对象数 | ≥ 99.99% | 现有：DLQ 未确认 > 0 |
| 积压 | `num_undelivered_messages` | Pub/Sub 指标 | < 1,000 | 现有：> `stream_backlog_alert_threshold`（默认 10000）持续 300 s |
| 写入可靠性 | `rate(ClickHouseProfileEvents_FailedInsertQuery[5m])` | GMP（9363 `/metrics`） | 0（< 0.1%） | 建议：> 0 持续 2 分钟 |
| 复制健康 | `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay`、`is_readonly` | GMP + `system.replicas` | delay < 10 s；`is_readonly = 0` | 建议：delay > 30 s |
| 合并健康 | `ClickHouseAsyncMetrics_MaxPartCountForPartition` | GMP + `system.parts` | 单分区 < 300 | 建议：持续 > 300 |
| 订单状态完整性 | 终态订单数 / 生产订单数 | `verify_e2e.sh --wait` | 100% 在 60 s 内 | 现有：`verify_e2e.sh` 超时失败（`WAIT_TIMEOUT=180`） |
| 金额不变量 | 零金额已支付类订单数 | SQL | 0 | 现有：`verify_e2e.sh` 非零退出；`002` 查询 6 |
| Gold 时效 | 每日 `gold` 分区行数 > 0 且 `updated_at` 当日 | gold 表查询 | 04:00 UTC 前 | 建议：定时检查 + 工作流失败告警 |
| Gold 对账 | gold `orders_paid` 与 ClickHouse 当日支付去重订单数差异 | 跨层 SQL | < 0.5% | 建议：日终对账任务 |

### 9.2 指标清单（分层）

| 层 | 指标 | 哪里看 | 含义 / 阈值 |
| --- | --- | --- | --- |
| Pub/Sub | `subscription/num_undelivered_messages` | Cloud Monitoring / `gcloud pubsub subscriptions describe` | 积压条数；>> 1,000 关注，> 10,000 持续 5 分钟告警 |
| Pub/Sub | `subscription/oldest_unacked_message_age` | Cloud Monitoring | 最老未确认消息年龄（秒），比条数更直接反映延迟；建议 > 60 s 告警（扩展项） |
| Pub/Sub | `subscription/expired_ack_deadline_message_count` | Cloud Monitoring | ack deadline（60 s）过期重投次数；突增说明处理过慢或 worker 异常 |
| Pub/Sub | DLQ 订阅 `num_undelivered_messages` | Cloud Monitoring | 当前告警条件 > 0；任何非零都要排查 |
| Dataflow | System Lag | Console 作业页 / Monitoring | 流式作业当前最大数据陈旧度；持续 > 30 s 关注 |
| Dataflow | Backlog（字节/秒） | Console | 积压与处理速率对比；决定扩容 |
| Dataflow | 当前 worker 数 vs `max_num_workers` | Console / Monitoring | 打满上限说明需要提高 `STREAM_MAX_WORKERS` 或换机型 |
| Dataflow | `dataflow_step` ERROR 日志 | Cloud Logging | `ClickHouseWriter` 连接/插入错误定位 |
| ClickHouse | `ClickHouseProfileEvents_FailedInsertQuery` | GMP `PodMonitoring` | 插入失败次数（rate）；> 0 告警 |
| ClickHouse | `ClickHouseProfileEvents_FailedSelectQuery` | GMP | 查询失败（看板 SQL 错误、超时等） |
| ClickHouse | `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay` | GMP | 副本最大绝对延迟（秒） |
| ClickHouse | `ClickHouseAsyncMetrics_MaxPartCountForPartition` | GMP | 单分区最大 part 数；持续 > 300 需排查合并与写入频次 |
| ClickHouse | `ClickHouseMetrics_Query` | GMP | 当前并发查询数；对比 `max_concurrent_queries` 评估水位 |
| ClickHouse | `system.parts` / `system.replicas` / `system.query_log` | 巡检 SQL | 见 [docs/operations.md](../../../docs/operations.md) §1 |
| GKE | Pod Ready / Restart / CPU / Mem / PVC 使用率 | GKE Console / Monitoring | ClickHouse Pod 未就绪、OOM、磁盘 80%+ 关注 |
| Dataproc / Workflows | 执行状态、耗时、DCU | `gcloud workflows executions`、`gcloud dataproc batches` | 失败立即排查；时长突增看数据量或小文件数 |
| 业务层 | 新鲜度、零金额、终态数、GMV | `verify_e2e.sh`、`002_dashboard_queries.sql` | 见 §9.4 |

### 9.3 常用日志查询

```bash
# Dataflow worker 错误（ClickHouseWriter 写入失败、解析异常等）
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50 --format='value(timestamp,textPayload)'

# 工作流执行日志
gcloud logging read 'resource.type="workflows.googleapis.com/Workflow" AND severity>=ERROR' --limit=20

# Dataproc batch driver 日志
gcloud dataproc batches list --region="$REGION" --limit=10
gcloud dataproc batches describe <BATCH_ID> --region="$REGION"
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50

# ClickHouse / Producer 容器日志
kubectl -n lakehouse logs clickhouse-server-0 -c clickhouse --tail=200
kubectl -n lakehouse logs -l app.kubernetes.io/name=orders-producer --tail=100
kubectl -n lakehouse logs clickhouse-keeper-0 --tail=100
```

### 9.4 告警策略与运行手册映射

| 告警（`infra/monitoring.tf`） | 条件（逐字段） | 通知 | 处置入口 | 演练对应 |
| --- | --- | --- | --- | --- |
| `lakehouse-<env>: events DLQ has messages` | 指标 `pubsub.googleapis.com/subscription/num_undelivered_messages`，资源 `pubsub_subscription`，`subscription_id = lakehouse-<env>-events-dlq-sub`，`> 0`，`duration 0s`，对齐 60s/`ALIGN_MAX` | `var.alert_notification_channel_ids`（默认空，需配置才真正发通知） | [docs/operations.md](../../../docs/operations.md) §7.1；§11 演练 D1 | D1（坏消息 → DLQ） |
| `lakehouse-<env>: stream subscription backlog high` | 同一指标，`subscription_id = lakehouse-<env>-events-stream`，`> stream_backlog_alert_threshold`（默认 10000），`duration 300s` | 同上 | 运维手册 §7.4；§5.4 调优 | D2（drain/重启作业）、D3（ClickHouse 节点故障） |

建议补充的告警（扩展项，代码未包含）：

```yaml
# 概念示例：Cloud Monitoring 告警策略（YAML 形式仅在 Terraform/Console 中可配置；文档用途）
# 1) 新鲜度：以自定义指标或基于日志的指标度量 now - max(ts)，> 60s 持续 5m
# 2) ClickHouse 写入失败：PromQL rate(ClickHouseProfileEvents_FailedInsertQuery[5m]) > 0
# 3) 复制延迟：ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay > 30
# 4) 工作流/批处理失败：基于 workflows 执行状态的日志指标
# 5) 金额不变量：定时运行的校验脚本失败 → 通过 Cloud Monitoring uptime check / 自定义指标告警
```

### 9.5 `verify_e2e.sh` 检查项逐条解析

```mermaid
sequenceDiagram
    autonumber
    participant U as make e2e-verify
    participant SM as Secret Manager
    participant K as kubectl exec clickhouse-server-0
    participant CH as reader 账号查询
    U->>SM: gcloud secrets versions access latest<br/>lakehouse-dev-clickhouse-reader-password
    Note over U: 只读账号，不暴露写入密码
    U->>CH: [1/5] 检查 system.tables 中 events/orders/order_paid 数量
    alt 传了 --wait 且 E2E_ORDERS > 0
        loop 每 SLEEP_SECONDS=5s，直到 WAIT_TIMEOUT=180s
            U->>CH: countIf(status IN terminal) FROM orders FINAL<br/>uniqExact(order_id) FROM orders FINAL
            Note over U: terminal >= E2E_ORDERS 则跳出，否则超时失败
        end
    else
        Note over U: 跳过等待（[2/5] 跳过等待）
    end
    U->>CH: [3/5] uniqExact(order_id) orders, uniqExact(event_id) order_paid, sum(amount_cents)
    U->>CH: [4/5] dateDiff('second', max(ts), now64(3)) FROM events<br/>countIf(amount_cents=0) FROM orders FINAL WHERE status IN (paid, delivered, refunded)
    U->>CH: [5/5] 状态分布 + 最近 5 分钟按国家 GMV
    U-->>U: 全部通过 → 打印 E2E VERIFY PASSED（退出码 0）；任一失败 → 非零退出
```

| 步骤 | 查询 | 通过条件 | 失败含义 / 对应排查 |
| --- | --- | --- | --- |
| 环境变量/取密 | `PROJECT_ID` 必填；`READER_SECRET` 默认 `lakehouse-<env>-clickhouse-reader-password` | 取到密码 | Secret 不存在（未 `make bootstrap`）或无权限 |
| [1/5] | `count() FROM system.tables WHERE database='lakehouse' AND name IN ('events','orders','order_paid')` | `= 3` | 未执行 `make ddl` 或 `make e2e-schema` |
| [2/5] | `countIf(status IN ('delivered','refunded','cancelled')) FROM orders FINAL`；`uniqExact(order_id)` | `terminal >= E2E_ORDERS`（`--wait` 且 `E2E_ORDERS>0`） | 数据未到齐：Dataflow 停滞、ClickHouse 写入失败、Producer 失败；**注意**此计数是全表口径且跨 shard 可能重复计数（§4.3） |
| [3/5] | `uniqExact(order_id) FROM orders FINAL`、`uniqExact(event_id) FROM order_paid FINAL`、`sum(amount_cents) FROM order_paid FINAL` | 三者均 `> 0` | 订单表为空 / 支付事件未到达 / 金额异常 |
| [4/5] | 新鲜度：`dateDiff('second', max(ts), now64(3)) FROM events`；零金额：`countIf(amount_cents = 0) FROM orders FINAL WHERE status IN ('paid','delivered','refunded')` | 新鲜度 `<= 120` 秒；零金额 `= 0` | 新鲜度失败多为“距上次生产已 > 2 分钟”或链路停滞；零金额非零说明上游契约或 payload 损坏 |
| [5/5] | 状态分布 + 最近 5 分钟按国家 GMV（TSV 缩进输出） | 仅展示，不设通过条件 | — |

脚本的环境变量：`PROJECT_ID`（必填）、`ENVIRONMENT`（默认 `dev`）、`NAMESPACE`（`lakehouse`）、`RELEASE`（`clickhouse`）、`CLICKHOUSE_READER_SECRET`、`WAIT_TIMEOUT`（180）、`SLEEP_SECONDS`（5）、`E2E_ORDERS`（0，未传时不等待）；参数仅识别第一个参数 `--wait`。

扩展建议（§9.6 详述）：在 `verify_e2e.sh` 中把终态计数改为 `uniqExactIf(order_id, status IN (...))` 以兼容多 shard；把 `--wait` 的统计范围限定到本次 `run_id`（可加一个按 `created_at >= 启动前时间` 的过滤或通过 `--run-id` 前缀过滤）；把新鲜度检查改为“与最近一次生产时间比较”或允许显式跳过。

### 9.6 补充数据质量校验（扩展项）

1. **SQL 断言**（只读账号，可做成定时任务）：

```sql
-- 断言 1：订单状态与版本号只出现合法组合
SELECT count() AS illegal_pairs
FROM lakehouse.orders FINAL
WHERE NOT ((status = 'created' AND version = 1)
        OR (status = 'paid' AND version = 2)
        OR (status = 'cancelled' AND version = 2)
        OR (status = 'delivered' AND version = 3)
        OR (status = 'refunded' AND version = 4));        -- 期望 0

-- 断言 2：所有已支付订单都存在支付事实（最近 1 小时）
SELECT count() AS paid_without_fact
FROM lakehouse.orders FINAL AS o
LEFT ANTI JOIN lakehouse.order_paid FINAL AS p
  ON o.order_id = p.order_id AND p.paid_at >= now64(3) - INTERVAL 1 HOUR
WHERE o.status IN ('paid', 'delivered', 'refunded')
  AND o.updated_at >= now64(3) - INTERVAL 1 HOUR;       -- 期望 0（注意分布式 JOIN 在小窗口可接受）

-- 断言 3：重复率（events 按 event_id 去重后不应有重复业务键）
SELECT count() - uniqExact(event_id) AS duplicate_rows
FROM lakehouse.events FINAL
WHERE ts >= now64(3) - INTERVAL 10 MINUTE;              -- FINAL 后期望 0
```

2. **Gold 行数与时效检查**：在 `make gold-run` 之后查询 gold 表（或用 Spark/SQL 客户端）：

```sql
-- 期望：每个 metric_date 的 (country, channel) 行数 ≤ 15，且 metrics 非负
SELECT metric_date, count() AS rows,
       sum(orders_created) AS created,
       sum(orders_paid) AS paid,
       sum(paid_amount_cents) AS paid_cents,
       sum(orders_paid) - sum(orders_delivered) AS paid_not_delivered,
       max(updated_at) AS last_refresh
FROM lakehouse.gold.daily_order_metrics
WHERE metric_date = DATE '2026-12-20'
GROUP BY metric_date;
-- 约束：created >= paid；paid_amount_cents >= 0；rows <= 15
```

3. **跨层对账（ClickHouse GMV vs Iceberg gold）**：按同一 UTC 日、同一国家 / 渠道比较“支付去重订单数”和“支付金额”：

```sql
-- ClickHouse（reader 账号）
SELECT country, channel,
       uniqExact(order_id) AS orders_paid,
       sum(amount_cents)   AS paid_amount_cents
FROM lakehouse.order_paid FINAL
WHERE paid_at >= toDateTime64('2026-12-20 00:00:00', 3, 'UTC')
  AND paid_at <  toDateTime64('2026-12-21 00:00:00', 3, 'UTC')
GROUP BY country, channel
ORDER BY country, channel;
```

```text
# Iceberg gold（Spark SQL）
SELECT country, channel, orders_paid, paid_amount_cents
FROM lakehouse.gold.daily_order_metrics
WHERE metric_date = DATE '2026-12-20'
ORDER BY country, channel;
```

对账规则：两者按 `(metric_date, country, channel)` 全外连接，`orders_paid` 差值应为 0（或允许 ClickHouse 侧因 90 天 TTL/回灌延迟产生极小差异），金额差值按 cents 应完全相等；差异超过 0.5% 需排查：是否同一事件落在不同 UTC 日边界、是否 ClickHouse 仍在合并未 FINAL、是否 silver 尚未合并（gold 用旧数据）、是否上游补发跨越了日期。

4. **跨层一致性的根本保障**：两层都源自同一批挂在相同字段语义上的事件契约，因此对账不需要复杂的字段映射；一旦需要引入派生规则（例如汇率换算、退款净额），必须在两侧使用相同的规则与版本，并把“规则版本”写入 gold 表或事件元数据（§13.1）。

---

## 10. 容量规划、性能调优与成本

### 10.1 从业务量到资源量的公式

```mermaid
flowchart LR
    A["订单量/日<br/>2,000,000"] --> B["事件量/日<br/>= 订单 × 3.03<br/>= 6.06M"]
    B --> C["平均事件速率<br/>= 6.06M / 86,400<br/>≈ 70 events/s"]
    B --> D["峰值事件速率<br/>= 峰值订单 350/s × 3.03<br/>≈ 1,060 events/s"]
    D --> E["Dataflow workers<br/>= ceil(峰值 / 单 worker 吞吐 300–600)<br/>→ 2–4, 取 4 并留余量"]
    D --> F["ClickHouse 插入频次<br/>= 64 桶 / 2s 缓冲<br/>≈ 32 次/s, 每 shard 16 次/s"]
    B --> G["bronze 日增<br/>= 6.06M × 100–150 B<br/>≈ 0.6–1.0 GB/日"]
    G --> H["GCS: 30d STANDARD →<br/>NEARLINE → 90d COLDLINE"]
    B --> I["ClickHouse 90d 逻辑<br/>= 6.06M × 90 × 100 B<br/>≈ 55 GB"]
    I --> J["物理 = 逻辑 × 副本数(2)<br/>→ PVC 500Gi × 4 Pod"]
```

| 资源量 | 公式 | 代入 | 结论 |
| --- | --- | --- | --- |
| 日事件量 | 订单数 × E[events/order] | 2,000,000 × 3.029 | 6.058M |
| 平均速率 | 日事件量 ÷ 86,400 | 6,058,000 ÷ 86,400 | ≈ 70 events/s |
| 峰值速率 | 峰值订单速率 × 3.03 | 350 × 3.03 | ≈ 1,060 events/s |
| 峰值 Pub/Sub 计费吞吐 | 峰值速率 × max(实际大小, 1 KB) | 1,060 × 1 KB | ≈ 1.06 MB/s |
| Dataflow workers | ⌈峰值速率 ÷ 单 worker 吞吐⌉，再留 1.5–2× 余量 | ⌈1060 ÷ 500⌉ × 2 ≈ 4 | `STREAM_MAX_WORKERS=4`（`n2-standard-4` 可再校准） |
| bronze 日增 | 日事件量 × 压缩后单行大小（100–150 B） | 6.06M × 100–150 B | 0.6–1.0 GB/日；1,440 文件/日 |
| ClickHouse 逻辑容量（90d） | 日事件量 × 90 × 100 B（含 orders/order_paid） | 6.06M × 90 × 100 B + 派生表 | 约 90–130 GB |
| ClickHouse 物理容量 | 逻辑 × replica 数（2）÷ shard 数（2）× 安全系数（1.5，合并临时 + TTL 未回收） | 110 GB × 2 ÷ 2 × 1.5 | ≈ 165 GB/Pod → `500Gi` PVC 约 3× 余量 |
| ClickHouse 单 Pod 内存 | 查询工作集 + 合并 + 字典 + 看板并发 | 近 5 分钟/1 小时窗口查询远小于全量 | 请求 8 GiB / 上限 24 GiB（生产 overlay）足够；需观察合并内存峰值 |
| ClickHouse CPU | 写入 16 次/s/shard + 查询 | 4 次/s 级别的小批 + 看板查询 | 生产 overlay 请求 2 / 上限 6 核；`max_server_memory_usage_to_ram_ratio=0.8` |
| Keeper | 3 副本（多数派 2） | 元数据量很小 | 每个 500m/1Gi 请求，20Gi PVC |
| Gold 日分区行数 | 国家数 × 渠道数（实际出现的组合） | ≤ 5 × 3 | ≤ 15 行/日 |
| GCS 存储分层 | 30 天内 STANDARD、30–90 天 NEARLINE、90 天后 COLDLINE | 日增 0.8 GB | 90 天 bronze ≈ 72 GB；1 年 ≈ 292 GB |

### 10.2 组件规格与容量建议

| 组件 | 开发默认 | 生产 overlay / 建议 | 说明 |
| --- | --- | --- | --- |
| ClickHouse server | 1 shard × 1 replica，100Gi，req 1/4Gi，lim 3/12Gi | 2 shard × 2 replica，500Gi，req 2/8Gi，lim 6/24Gi，PDB `minAvailable: 2`，`PodMonitoring` 开，`loadBalancerSourceRanges: 10.0.0.0/8` | 单 shard 仅用于开发；副本负责 HA 与读，shard 负责写并行 |
| Keeper | 1 副本，10Gi | 3 副本，20Gi，req 500m/1Gi，lim 2/2Gi | 3 副本容忍 1 节点故障 |
| ClickHouse 节点池 | `n2-standard-4`，min 1 / max 3，非 Spot，污点 `workload=clickhouse` | `clickhouse_min_nodes=2`（README 生产差异），按 Pod 数扩容 | 每节点最多 2 个 server Pod（2×2=4 vCPU 请求）→ 4 Pod 至少 2 节点；加 Keeper 建议 3 节点 |
| general 节点池 | `e2-standard-2`，Spot，min 1 / max 3 | 按 Producer/辅助负载调整 | 承载 Producer Pod（2 副本 × 250m 请求）绰绰有余 |
| Dataflow | `max_num_workers=2`，`n1-standard-2`，30GB | `max_num_workers=4`–`8`，可选 `n2-standard-4` | `make stream-deploy STREAM_MAX_WORKERS=4 STREAM_WORKER_MACHINE_TYPE=n2-standard-4` |
| Dataproc Serverless | runtime 2.3（Spark 4.0），Iceberg 1.10.1 | 保持；按扫描量调 batch 资源（未显式配置，默认自动） | 日批 1–3 分钟，gold 1–3 分钟 |
| GCS | STANDARD + 生命周期降冷 + 版本化（保留 3 个非当前版本） | 保持 | `bronze/` 降冷；`temp/` 7 天清理 |
| Pub/Sub | 保留 7 天，ack 60 s，重试 1–60 s，DLQ 5 次 | 保持 | 吞吐远低于配额（单 topic 常规配额为 MB/s 级，以官方配额页为准） |

### 10.3 写入 parts 压力与物化视图调优

ClickHouse 的 `ReplacingMergeTree` 在后台合并 part；小批写入越频繁，产生的 part 越多，合并压力越大，若不及时合并会出现 `Too many parts`（写入被延迟甚至拒绝）。订单实例的写入画像：

| 指标 | 计算 | 数值 | 含义 |
| --- | --- | --- | --- |
| 每窗口事件数 | 峰值 1,060/s × 4 s 窗口 | ≈ 4,240 | 4 s 窗口全集群 |
| 每桶每窗口事件数 | 4,240 ÷ 64 桶 | ≈ 66 | 远小于 `batch_size=5000`，不会因“满”触发 |
| 触发方式 | `max_buffering_duration_secs=2.0` 定时器 | 每桶每 2 s 一次 | 低峰时每桶可能只有几条甚至 0 条；有数据才产生批次 |
| 全集群插入次数 | 64 桶 × (1/2s) × 活跃桶比例 | 上限 ≈ 32 次/s（全窗口持续流量） | 每 shard 约 16 次/s |
| 单次行数 | 66 行等价（按窗口均摊） | 几十行 | 典型“小 part” |
| 每 shard 日 part 增量（未合并） | 16 次/s × 86,400 s × 16 倍余量 | 理论上百万级，实际随合并大幅下降 | 需要监控 `MaxPartCountForPartition` 与 `system.parts` |
| 目标 | 单分区 active parts < 300（报警线） | `ClickHouseAsyncMetrics_MaxPartCountForPartition` | 持续超过需要干预 |

调优手段（按推荐顺序）：

1. 观察后再调：`SELECT table, partition, count() AS parts, sum(rows) FROM system.parts WHERE active GROUP BY table, partition ORDER BY parts DESC LIMIT 20;`（[docs/operations.md](../../../docs/operations.md) §1）。
2. 降低插入频次：`--clickhouse_shards=16`（把 64 桶降到 16 桶，插入次数减为 1/4，每桶行数 ×4，并行写入降低）；或把 `--clickhouse_max_buffering_seconds` 提到 4 s（延迟 +2 s，parts 减半）。两个参数都由 `ingest.py` 提供，需通过修改 `Makefile` 的 `STREAM_ARGS` 或直接命令行追加参数后 `stream-deploy`/`stream-update`（属于运行参数变更，通常兼容）。
3. 降低单批写入开销：`--clickhouse_batch_size` 下调（如 2000）可减少单次插入耗时，但在本实例流量下几乎不触发，收益有限。
4. 写入侧：`insert_distributed_sync=1` 保证可见性；若 parts 压力来自 `events_local` 的 Distributed 同步扇出，升级 ClickHouse shard 数可线性分摊。
5. 表级：`index_granularity=8192` 已是默认合理值；`orders_local` 数据量最小、单键点查，无需额外跳数索引。若后续出现按 `country/channel` 的慢查询再考虑物化投影或聚合表（扩展项）。
6. 合并相关设置（`parts_to_delay_insert`、`max_parts_in_total` 等）默认值一般足够；**除非确认瓶颈，不要随意修改 ClickHouse 内部合并参数**，优先从写入频次与 shard 数入手。
7. 对 `orders`/`order_paid` 的 TTL/分区清理若加入（扩展项），按月 `DROP PARTITION` 比逐行 TTL 删除更轻量。

### 10.4 Gold 作业运行时与调优

| 因素 | 估算 | 影响 |
| --- | --- | --- |
| 读取数据量 | 当日 silver 分区 6.06M 行 ≈ 0.6–1.0 GB Parquet | 10–30 s（含 Spark 启动 30–60 s） |
| 去重与解析 | `dropDuplicates(event_id)`（按 2–4 分区 shuffle）+ `from_json` | 10–30 s |
| 聚合 | 按 `country, channel`（15 组）做 `countDistinct`（两组 distinct：order_id、user_id） | distinct 聚合是主要 shuffle 成本；6M 行数据在 2–4 DCU 上约 30–90 s |
| MERGE | 目标表 ≤ 15 行/日，按分区读写元数据 | 秒级 |
| 读回校验 | 读一个分区（≤15 行） | 秒级 |
| 总计 | 1–3 分钟（首次冷启动可能 3–5 分钟） | 与 `GOLD_DATE` 的日分区大小成正比；回刷 90 天 = 90 次调用 |

调优点：

- 如果数据量增长到每日 5,000 万单（事件量 ×25，约 150M 行/日），`gold` 仍很轻（15 行），瓶颈是 silver 分区扫描与 distinct shuffle；可把 `events_df` 先按 `event_type` 过滤再解析、或把 `countDistinct` 改为先按 `(country, channel, event_type, order_id)` 去重再 `count`（减少 distinct 内部状态）；必要时把日期范围扩大为回刷区间，一次作业处理多天，降低 Spark 启动开销。
- `batch-run` 的 `--lookback-hours=24`：每次扫描最近 24 小时修改的 bronze 文件并 MERGE 去重，数据量是“日增 × 1（24 小时窗口）”；若上游延迟明显需调大到 48/72，代价是扫描量线性增长。
- `iceberg_maintenance.py`：`rewrite_data_files` 的 `min-input-files=5`、目标 128 MB；按周运行合并小文件。随着每日新增文件数（1,440 个 bronze → silver 小文件量取决于 Spark 输出分区数）增长，可把维护频率提到每日（扩展项）。

### 10.5 成本驱动与月估算（示意）

> **价格说明**：下表的单价为**示意假设**（asia-east1、按需/Spot 混合、2026 年量级），仅用于教学如何拆解成本驱动；实际账单必须以 [Google Cloud 定价页](https://cloud.google.com/pricing) 与 Billing 报表为准。地域、承诺折扣、免费额度、大促峰值都会显著改变结果。

| 成本项 | 计费维度 | 假设单价（示意） | 用量假设 | 月估算（示意） | 占比 |
| --- | --- | --- | --- | --- | --- |
| GKE ClickHouse 节点池 | 节点小时（n2-standard-4，按需） | ≈ $0.24/节点·h | 3 节点 × 730 h（2 shard × 2 replica + 3 Keeper 需至少 3 节点） | ≈ $526 | 55–60% |
| GKE general 节点池 | 节点小时（e2-standard-2，Spot） | ≈ $0.07/节点·h | 2 节点 × 730 h | ≈ $102 | 10% |
| Dataflow 流式 | worker vCPU·h + 内存·h（含 Streaming Engine/Shuffle 粗估） | ≈ $0.11/worker·h（n1-standard-2 综合） | 平均 2.5 worker × 730 h（白天 2、峰值 4） | ≈ $200 | 20% |
| Pub/Sub | 吞吐（最小 1 KB/条）+ 出口 | ≈ $40/TiB | 6.06M 条/日 × 30 × 1 KB ≈ 0.18 TiB | ≈ $7（另计出口/重试 ≈ $10–20） | 2–3% |
| GCS | 存储（STANDARD/NEARLINE/COLDLINE 混合）+ 操作 | ≈ $0.015/GB·月（混合） | 活跃数据 ≈ 300–400 GB（bronze 90d + Iceberg 1 年） | ≈ $5–8 + 操作 ≈ $3 | 1% |
| Dataproc Serverless | DCU·h | ≈ $0.10/DCU·h（示意） | 日批 10 DCU·min + gold 4 DCU·min ≈ 7 DCU·h/月 | ≈ $1–5 | <1% |
| Cloud NAT | 处理 GB + NAT 网关小时 | ≈ $0.045/GB + $0.044/h | 出网少量（pip/镜像拉取） | ≈ $10–20 | 2% |
| Internal LoadBalancer | 转发规则小时 | ≈ $0.025/h | 1 个 | ≈ $18 | 2% |
| Secret Manager / Artifact Registry / Logging / Monitoring | 版本、存储、日志摄入 | 低额 | 少量 | ≈ $5–20 | 2% |
| **合计** | — | — | — | **≈ $870–1,000/月** | 100% |

从表中能学到的成本结论：

1. **常驻计算（GKE 节点）占大头**：ClickHouse 节点池用非 Spot 是可用性代价；优化方向是合理定规格（不要盲目升到 n2-standard-8）、精简 Keeper 资源、通用池继续用 Spot。
2. **Dataflow 是第二大项**：`STREAM_MAX_WORKERS` 是成本旋钮；不要为了“安心”把上限设成 32，按 Backlog 与 System Lag 校准；持久化状态/窗口越大成本越高（`--clickhouse_window_seconds` 越长，状态存储与 shuffle 越贵）。
3. **存储很便宜，但也不能无限留**：bronze 生命周期自动降冷；ClickHouse 90 天 TTL 控制热数据；Iceberg 快照过期防元数据与小文件撑着存储；gold 几乎没有存储成本。
4. **零流量的心态是错误的**：没有流量时 Dataflow 仍会有最小 worker 常驻（流式作业没有 0 worker），Pub/Sub 不收费但 GKE 节点照常计费——这就是为什么“dev 用完 `make tf-destroy`（数据桶不删）”是仓库文档强调的降本手段。
5. **规模效应**：订单量 ×100 时，Pub/Sub 与 GCS 线性增长；ClickHouse 可通过增加 shard/节点线性扩展；Dataflow 主要通过 worker 数与机型扩展；GKE 节点池可从 3 节点扩到 6–9 节点（每节点 2 个 ClickHouse Pod）。

### 10.6 扩容与变更流程（取舍）

```mermaid
flowchart TD
    A["需要扩容"] --> B{"瓶颈在哪?"}
    B -->|"流式吞吐/积压"| C["make stream-update<br/>STREAM_MAX_WORKERS=8<br/>或 STREAM_WORKER_MACHINE_TYPE=n2-standard-4"]
    C --> C1{"仍积压?"}
    C1 -->|"是"| D["ClickHouse 写入侧:<br/>降 --clickhouse_shards 频次<br/>生产 helm upgrade 增 shard/节点<br/>(docs/operations.md §6)"]
    B -->|"ClickHouse 存储"| E["在线扩 PVC(CSI 支持)<br/>同步调 server.storage 保持一致<br/>校验 TTL 与分区清理"]
    B -->|"ClickHouse 读并发/HA"| F["helm upgrade 调 server.replicas 2→3<br/>新 Pod 自动从同 shard 副本同步"]
    B -->|"批处理变慢"| G["调 --lookback-hours、维护频率<br/>或升级 Dataproc 资源/拆分区"]
    C --> H["变更后验证: System Lag、积压、<br/>FailedInsertQuery、MaxPartCountForPartition"]
    D --> H
    E --> H
    F --> H
    G --> H
```

| 变更 | 命令 / 配置 | 兼容性 / 风险 | 回滚 |
| --- | --- | --- | --- |
| 流式 worker 数与机型 | `make stream-update STREAM_MAX_WORKERS=8 STREAM_WORKER_MACHINE_TYPE=n2-standard-4` | 运行参数变更，通常可原地更新；更新期间不停消费 | `make stream-update` 回原参数 |
| 流式拓扑变更（改窗口/分桶） | 先 `gcloud dataflow jobs drain <JOB_ID>`，再 `make stream-deploy` | 不兼容更新会被拒绝；drain 期间 Pub/Sub 保留 7 天消息，不丢 | 重新提交旧参数 |
| ClickHouse 扩容副本 | `helm upgrade clickhouse charts/clickhouse -n lakehouse -f charts/clickhouse/values-prod.yaml --set server.replicas=3 ...` | 滚动替换按序号；PDB `minAvailable: 2` 防同时驱逐；新副本从同 shard 同步 | `helm rollback clickhouse -n lakehouse` |
| ClickHouse 扩容 shard | 调 `server.shards` + 扩 `clickhouse` 节点池（`clickhouse_min_nodes`/`max_nodes`、机型） | 新写入会落到新 shard；历史数据不会自动再平衡，需要 reshard 或接受倾斜；DDL 通过 `ON CLUSTER` 下发 | 谨慎，预留维护窗口（运维手册 §6） |
| PVC 扩容 | GKE CSI `premium-rwo` 在线扩容 + 改 `server.storage` | 只增不减；需确认 StorageClass 允许扩容 | 不可回缩，需备份重建 |
| bronze 窗口/分片 | 修改 `STREAM_ARGS` 或 `ingest.py` 默认值 + drain/重提 | 影响文件数；兼容性检查可能拒绝窗口变化（视为拓扑变更） | drain + 旧参数重新提交 |
| 批处理 lookback | 调整 `infra/variables.tf` 的 `batch_lookback_hours` 并 `make tf-apply`，同步 `Makefile` 的 `BATCH_ARGS`（手动运行时） | 扫描量随窗口线性增长 | 调回原值 |
| Iceberg 保留策略 | `iceberg_retain_days` / `iceberg_retain_last_snapshots`（Terraform 变量） | 过期过快会失去时间旅行能力 | 调大 |
| TTL / 分区清理（扩展） | `ALTER TABLE ... MODIFY TTL ...` | 会删除旧数据；需评估对账与重放需求 | 无法恢复已删除分区，只能从 bronze 重建 |

---

## 11. 可靠性演练（故障注入 Playbook）

> 所有演练**只在 dev 环境**执行，并记录开始/结束时间与基线指标（订单总数、`events` 行数、gold 行数等）。演练结束后确认系统恢复基线。

### 11.1 演练总览与爆炸半径

```mermaid
flowchart LR
    subgraph FAULTS["故障注入"]
        F1["D1 坏消息<br/>(非法 JSON / 毒消息)"]
        F2["D2 Dataflow drain/重启"]
        F3["D3 删除 ClickHouse Pod"]
        F4["D4 Gold 重跑两次"]
        F5["D5 密钥轮换"]
        F6["D6 Producer SIGTERM"]
    end
    subgraph DETECT["检测"]
        T1["GCS deadletter /<br/>DLQ 未确认 > 0 告警 /<br/>dataflow_step ERROR 日志"]
        T2["System Lag、订阅积压、<br/>verify_e2e --wait 超时"]
        T3["system.replicas is_readonly、<br/>clickhouse Pod Ready 波动、<br/>verify 失败"]
        T4["gold rows_for_date 不变、<br/>updated_at 变化"]
        T5["worker 认证错误日志、<br/>FailedInsertQuery、DLQ 告警"]
        T6["Pod 日志无 publish failed、<br/>退出码 0"]
    end
    subgraph RECOVER["恢复"]
        R1["修复上游 → 重发 → 幂等吸收"]
        R2["重新 make stream-deploy →<br/>订阅保留期消息不丢"]
        R3["副本自动同步 / 重建 PVC；<br/>单副本需从 bronze 回灌"]
        R4["无需恢复（幂等即为验证目标）"]
        R5["先加版本 → make secrets →<br/>重启 ClickHouse → drain+重提作业"]
        R6["无需恢复（零失败退出）"]
    end
    F1 --> T1 --> R1
    F1 --> T2
    F2 --> T2 --> R2
    F3 --> T3 --> R3
    F4 --> T4 --> R4
    F5 --> T5 --> R5
    F6 --> T6 --> R6
```

| 演练 | 注入目标 | 爆炸半径 | 预期业务影响 | 恢复时间（经验） |
| --- | --- | --- | --- | --- |
| D1 坏消息 | 单条/少量消息 | 仅坏消息本身；不阻塞主链路 | 无（校验脚本仍应通过；若用毒消息触发 DLQ 则对应批次延迟） | 修复后重发即恢复 |
| D2 Dataflow drain/重启 | 整个流式作业 | 消费暂停（Pub/Sub 保留消息）；bronze/ClickHouse 写入暂停 | 实时看板停止更新（数据延迟增加），无丢失 | 重新提交后 1–3 分钟 worker 就绪，积压随处理速率消化 |
| D3 删除 ClickHouse Pod | 单 Pod（dev 单副本会中断服务） | 单 shard/整集群（dev）；生产多副本时同 shard 的另一副本继续服务 | dev：写入/查询短暂失败；生产：只读与写入切换副本，复制补齐 | 准确恢复时间取决于数据量与复制队列 |
| D4 Gold 重跑 | 批作业 | 仅 gold 表对应分区 | 无 | 立即 |
| D5 密钥轮换 | ClickHouse 写入账号 + Dataflow | 轮换期间写入认证失败（若顺序错误）；DLQ 风险 | 实时链路短暂中断或延迟 | 按顺序执行时几乎无感（drain 期间积压） |
| D6 Producer SIGTERM | 单个 Producer 进程/Pod | 该 Pod 不再发起新发布，在途消息完成 | 生产速率短暂减半（另一副本仍在） | 秒级 |

### 11.2 D1：非法消息与毒消息（GCS deadletter / Pub/Sub DLQ）

**目标**：验证两条死信路径都不会阻塞主链路，且能被发现与回放。

```bash
# 记录基线
make e2e-verify E2E_ARGS="--wait" || true

# D1-A 非法 JSON（不会进入主链路，走 GCS deadletter；消息被 ack，不进 Pub/Sub DLQ）
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" --message='{not-json'
# D1-B 缺必填字段
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" --message='{"event_id":"bad-1","event_type":"order_paid"}'
# D1-C 超长 event_id（>256 字符）
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" --message="{\"event_id\":\"$(printf 'x%.0s' {1..300})\",\"event_type\":\"order_paid\",\"ts\":$(date +%s)000}"

# 等待一个 bronze/deadletter 窗口（60s）后查看
sleep 70
gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 5
gcloud storage cat "gs://${BUCKET}/deadletter/events/<latest>.jsonl" | head -n 3
```

预期行为（示意）：

```text
{"error": "invalid JSON: Expecting property name enclosed in double quotes...", "raw": "{not-json"}
{"error": "missing required field: ts", "raw": "{\"event_id\":\"bad-1\",\"event_type\":\"order_paid\"}"}
{"error": "event_id exceeds 256 characters", "raw": "{\"event_id\":\"xxxx...\"..."}
```

- 检测：GCS 死信文件（现有告警未覆盖，建议补充按对象数/日志 ERROR 告警）；`gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR'` 中不应出现主链路异常。
- 爆炸半径：仅这三条消息；主链路继续处理正常事件，`orders`/`order_paid` 中不会出现它们。
- 恢复：无需恢复；若确需处理，修正消息后重新发布到 `${TOPIC}`（下游幂等）。
- 变体 D1-D（传输死信 / DLQ 告警）：

```bash
# 1) 让 ClickHouse 暂时不可写（dev：把写入账号密码临时改错，或用防火墙/停止 Pod 方式）
#    最安全的做法是在 dev 中临时缩放 ClickHouse 使连接失败（注意：单副本 dev 环境）
kubectl -n lakehouse scale statefulset/clickhouse-server --replicas=0   # dev only!
sleep 3
# 2) 发几条正常事件（或直接发一条保证进主链路的事件）
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" \
  --message="{\"event_id\":\"dlq-drill-1\",\"event_type\":\"order_paid\",\"ts\":$(date +%s)000,\"source\":\"drill\",\"payload\":{\"order_id\":\"ord-drill-1\",\"user_id\":\"usr-000001\",\"status\":\"paid\",\"amount_cents\":1000,\"currency\":\"USD\",\"country\":\"US\",\"channel\":\"web\",\"created_at_ms\":$(date +%s)000,\"version\":2}}"
# 3) 观察 Dataflow 重试（ack deadline 60s、退避 1–60s、最多 5 次投递 → 预计数分钟内进入 DLQ）
sleep 240
gcloud pubsub subscriptions pull "lakehouse-${ENVIRONMENT}-events-dlq-sub" --project "$PROJECT_ID" --limit=10 --auto-ack
gcloud monitoring time-series list --project "$PROJECT_ID" \
  --filter='metric.type="pubsub.googleapis.com/subscription/num_undelivered_messages" AND resource.labels.subscription_id="lakehouse-dev-events-dlq-sub"' 2>/dev/null || true

# 4) 恢复 ClickHouse 并等待就绪
kubectl -n lakehouse scale statefulset/clickhouse-server --replicas=1
kubectl -n lakehouse rollout status statefulset/clickhouse-server --timeout=300s

# 5) 回放：从 DLQ 取出消息（注意 DATA 为 base64），解码修复后重新发布到主 topic
gcloud pubsub subscriptions pull "lakehouse-${ENVIRONMENT}-events-dlq-sub" --project "$PROJECT_ID" --limit=5 --format=json
```

预期：DLQ 订阅出现未确认消息，`events DLQ has messages` 告警触发（若配置了通知渠道）；恢复 ClickHouse 并回放后，`verify_e2e.sh` 应重新通过。注意：`dlq-drill-1` 这类手工消息的 `payload.order_id` 合法时会被计入 `orders` 与 `order_paid`，演练后如需干净数据可换环境或接受它。

### 11.3 D2：Dataflow 作业 drain 与重启（零数据丢失）

**目标**：验证不兼容变更/发布时通过 drain 停止旧作业、重新提交新作业，期间**消息不丢失**，且恢复后数据最终一致（幂等）。

```bash
# 0) 基线与作业 ID
make e2e-verify E2E_ARGS="--wait" || true
JOB_ID="$(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)' | head -n 1)"
echo "JOB_ID=$JOB_ID"

# 1) Drain 旧作业（停止拉取新消息，处理完窗口与在途数据后以 DRAINED 结束）
gcloud dataflow jobs drain "$JOB_ID" --region="$REGION"
gcloud dataflow jobs describe "$JOB_ID" --region="$REGION" --format='value(currentState)'
# 预期：由 RUNNING → DRAINING → DRAINED（可能需要 1–5 分钟让窗口关闭）

# 2) 在作业 drained 期间继续发布一批事件（验证订阅缓冲不丢）
E2E_ORDERS=200 E2E_RATE=200 make e2e-produce
gcloud pubsub subscriptions describe "lakehouse-${ENVIRONMENT}-events-stream" --project "$PROJECT_ID" \
  --format='value(numUndeliveredMessages)'
# 预期：未确认消息数 > 0（订阅保留 7 天内不会丢）

# 3) 重新提交作业（同一 job_name，作业已完成可重名提交）
make stream-deploy
sleep 120
gcloud dataflow jobs list --region="$REGION" --status=active
# 4) 等待消费与校验
E2E_ORDERS=200 make e2e-verify E2E_ARGS="--wait"
```

预期行为与判定：

- 旧作业状态 `DRAINED`（非 `CANCELLED`）；drain 期间 Pub/Sub 未确认消息数上升；`make stream-deploy` 后新作业 `Running`，积压逐步归零。
- **零丢失判定**：drain 前后对比 `lakehouse.orders` 的唯一 `order_id` 数（`uniqExact(order_id) FROM orders FINAL`）应只增不减，且增量等于刚生产的 200 单；bronze 文件数按窗口继续增长；`verify_e2e.sh --wait` 通过。
- 爆炸半径：整个实时链路暂停（看板不更新）；离线链路不受影响（bronze 文件已落盘部分仍可被 `batch-run` 读取）。
- 检测：Dataflow 作业状态、订阅积压、`verify_e2e.sh --wait` 超时。
- 恢复：新作业运行 + 积压消化；若 drain 卡住超过预期，可 `gcloud dataflow jobs describe --full` 看剩余水印/步骤，必要时按运维手册 §7.3 处理。
- 回滚：`make stream-deploy` 使用与之前相同的参数即可（代码未变）。

### 11.4 D3：删除一个 ClickHouse server Pod（副本重同步）

**目标**：理解单副本（dev）与多副本（prod）形态下 Pod 丢失的影响与恢复。

```bash
# 基线：复制状态与数据量
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client \
  --user lakehouse --password "$CH_PW" --query "
SELECT database, table, is_readonly, queue_size, absolute_delay, total_replicas, active_replicas
FROM system.replicas"
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client \
  --user lakehouse --password "$CH_PW" --query "SELECT uniqExact(order_id) FROM lakehouse.orders FINAL"

# 1) 注入：删除 Pod（StatefulSet 会重建同名 Pod 及其 PVC 绑定）
kubectl -n lakehouse delete pod clickhouse-server-0
# 2) 观察
kubectl -n lakehouse get pods -l app.kubernetes.io/component=server -w
kubectl -n lakehouse describe pod clickhouse-server-0 | tail -n 20
```

预期行为：

| 拓扑 | 删除 Pod 后 | 恢复机制 | 预期恢复时间 |
| --- | --- | --- | --- |
| dev（1 shard × 1 replica，`server-0`） | 服务中断：写入（Dataflow）与查询全部失败；Dataflow 重试批次（不 ack），超时后消息回 Pub/Sub 重投，极端情况下 5 次后进 DLQ | StatefulSet 重建 `server-0` 并挂回原 PVC（数据仍在，不需要重同步）；Keeper 元数据恢复 | Pod Ready 约 1–3 分钟；积压随后消化 |
| prod（2 shard × 2 replica） | 仅该副本不可用；同 shard 的另一副本（`server-1` 或 `server-3`）继续读写；PDB `minAvailable: 2` 防滚动/驱逐同时打掉多个 | 新 Pod 挂回 PVC 后从同 shard 副本的复制队列拉取缺失 part（`is_readonly=0`、`queue_size` 先升后降为 0） | 秒级到分钟级，取决于缺失数据量；`absolute_delay` 应回到 0 |

- 检测：`kubectl get pods`、`system.replicas`（`is_readonly` 必须为 0、`queue_size`/`absolute_delay` 不应持续增长）、`verify_e2e` 失败、`ClickHouseProfileEvents_FailedInsertQuery` 上升、Dataflow ERROR 日志。
- 爆炸半径：dev 全量；prod 单副本（若配置 `replicas=2` 且 PDB 生效）。PVC 损坏（非仅 Pod 删除）时 prod 需删除异常 PVC 并重建（运维手册 §3），dev 需要从 bronze 回灌。
- 恢复验证：`make e2e-verify E2E_ARGS="--wait"`；`SELECT count() FROM system.parts WHERE active` 无异常；排空 `system.replication_queue`。
- 注意：**不要**在 dev 环境同时手动删除 PVC，除非你打算演练回灌；演练前确认 `kubectl get pvc` 与数据量可接受。

### 11.5 D4：Gold 作业重跑两次（幂等 MERGE）

**目标**：证明同一天运行两次 `make gold-run` 不会产生重复行、不会改变指标，只刷新 `updated_at`。

```bash
# 前提：silver 已包含目标日期数据（见 §6.5）。使用一个确定日期便于比较。
GOLD_DATE=2026-12-20

# 第一次
make gold-run GOLD_DATE=$GOLD_DATE
# 查看 driver 日志中的 [orders-gold] 汇总行（gcloud workflows 输出或 Cloud Logging）
# 记录行数与金额（可在 Spark/BI 中查询，或用 gcloud dataproc batches describe 查看日志）

# 第二次：完全相同的参数再跑一次
make gold-run GOLD_DATE=$GOLD_DATE

# 对比：同一日期分区的行数、指标合计必须完全相同，仅 updated_at 变新
```

预期行为：

- 两次运行的日志形如：

```text
# 第一次
[orders-gold] merged=10 rows_for_date=10 orders_paid=978 paid_amount_cents=13291444
# 第二次
[orders-gold] merged=10 rows_for_date=10 orders_paid=978 paid_amount_cents=13291444
```

- 表行数保持 10（不翻倍）；`updated_at` 第二次更新；`metric_date` 分区内没有重复 `(country, channel)` 组合。
- 爆炸半径：仅 gold 表当日（或指定日期）分区；不触碰 silver/bronze/ClickHouse。
- 检测：`rows_for_date` 与 `merged` 一致；对比两次的指标值；可附加查询 `SELECT metric_date, country, channel, count() FROM lakehouse.gold.daily_order_metrics GROUP BY ALL HAVING count() > 1`（应无结果）。
- 恢复：无需恢复。若因数据更新（补数后）导致指标变化，重跑即得到最新值，符合预期。
- 扩展演练：先 `--allow-empty` 场景（在没有数据的日期运行），验证不会把已有分区清空。

### 11.6 D5：密钥轮换的冲击与有序操作

**目标**：验证按 [docs/operations.md](../../../docs/operations.md) §5 的轮换步骤执行后，写入链路短暂无感恢复；并观察“顺序错误”时会发生什么。

```bash
# 记录当前版本与作业
gcloud secrets versions list "lakehouse-${ENVIRONMENT}-clickhouse-password" --project "$PROJECT_ID"
JOB_ID="$(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)' | head -n 1)"

# 1) 新增密码版本（保留旧版本供回滚）
python -c 'import secrets; print(secrets.token_urlsafe(24), end="")' | \
  gcloud secrets versions add "lakehouse-${ENVIRONMENT}-clickhouse-password" --project "$PROJECT_ID" --data-file=-

# 2) 同步 Kubernetes Secret
make secrets

# 3) 滚动重启 ClickHouse server Pod，使新密码生效
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse rollout status statefulset/clickhouse-server

# 4) 重启 Dataflow 作业，让 worker 重新读取最新密码
gcloud dataflow jobs drain "$JOB_ID" --region="$REGION"
make stream-deploy

# 5) 验证
make e2e-verify E2E_ARGS="--wait"
```

预期与机理：

| 阶段 | 现象 | 原因 |
| --- | --- | --- |
| 步骤 1–2 | Secret Manager 出现新版本；K8s Secret `clickhouse-credentials` 更新；**ClickHouse 此时仍用旧密码**（Pod 环境变量来自启动时） | `users-lakehouse.xml` 用 `<password from_env="CH_WRITER_PASSWORD">`，环境变量变更要等 Pod 重启 |
| 步骤 3 | StatefulSet 滚动重启（dev 单副本会短暂不可用；prod 逐个替换并由 PDB 保护）；新密码生效，**旧密码立即失效** | ClickHouse 用户配置只认环境变量里的当前密码 |
| 步骤 3 与 4 之间 | Dataflow worker 仍持有旧密码的连接/密码缓存，写入失败（日志 `Authentication failed`），批次重试；可能触发 `FailedInsertQuery` 上升与订阅积压 | `ClickHouseWriter.setup()` 在 worker 启动时读取 `versions/latest` 一次并建连，不会热更新 |
| 错误顺序：先重启 ClickHouse 再 drain Dataflow 且积压大 | 重试可能耗尽 5 次投递进 DLQ | 订阅 `max_delivery_attempts=5`；减少风险的做法是先 drain 再改密码（期间 Pub/Sub 保留消息），或用更小的切换窗口 |
| 步骤 4 后 | 新 worker 读取新密码建连成功；积压消化；`verify_e2e --wait` 通过 | — |
| 回滚 | 若需回滚，可把旧版本重新设为 `latest`（`gcloud secrets versions add` 或销毁新版本并 `make secrets` + 重启），但通常无需 | 新密码一旦被 ClickHouse 接受，回滚也要重启 Pod |

- 爆炸半径：写入账号轮换影响所有写入者（Dataflow + 运维 DDL）；只读账号轮换（`lakehouse-<env>-clickhouse-reader-password`）只需 `make secrets` + 重启 server，不影响写入；校验脚本会自动读取新版本。
- 更稳妥的顺序（推荐运维实践）：先 `gcloud dataflow jobs drain <JOB_ID>`（停止拉取，消息留在 Pub/Sub 7 天）→ 加新版本 → `make secrets` → 重启 ClickHouse → `make stream-deploy`；这样切换窗口内没有“旧密码持续重试”的噪音。
- 检测：Dataflow ERROR 日志中的认证失败、`ClickHouseProfileEvents_FailedInsertQuery`、`verify_e2e --wait` 超时、订阅积压、DLQ 告警。
- 清理：新密码验证生效后再 `gcloud secrets versions disable <OLD_VERSION> --secret=...`（不要立即 destroy，便于回滚）。

### 11.7 D6：Producer SIGTERM 优雅退出（零失败发布）

**目标**：验证 Producer 在收到终止信号时停止生成新订单、清空在途 future、打印摘要并以 0 退出；K8s 上表现为滚动更新/驱逐零失败。

```bash
# 方式 A：本地进程演练（持续模式）
python examples/orders-realtime/producer/order_event_producer.py \
  --project="$PROJECT_ID" --topic="${TOPIC}" --orders=0 --rate=200 \
  --run-id="sigterm-drill-$(date -u +%s)" > /tmp/producer.log 2>&1 &
PROD_PID=$!
sleep 5
kill -TERM "$PROD_PID"        # 等价于 kubectl delete pod / 滚动更新发 SIGTERM
wait "$PROD_PID"; echo "exit_code=$?"
tail -n 5 /tmp/producer.log

# 方式 B：GKE Pod 演练（若已按第 8 章部署）
kubectl -n lakehouse logs -l app.kubernetes.io/name=orders-producer --tail=3
kubectl -n lakehouse delete pod -l app.kubernetes.io/name=orders-producer --wait=false
kubectl -n lakehouse rollout status deployment/orders-producer --timeout=120s
kubectl -n lakehouse logs -l app.kubernetes.io/name=orders-producer --tail=20 | grep -E 'received signal|publish failed|waiting for in-flight'
```

预期行为：

- 日志依次出现 `received signal=15, shutting down gracefully` → `waiting for in-flight publishes, run_id=...` → JSON 摘要（`events_failed` 为 0，`orders` 为退出前已生成的单数）；退出码 `0`。
- 在途消息全部被确认；订阅端无需任何“补发”即最终看到全部已生成订单。
- 检测：汇总行 `events_failed == 0`；`grep "publish failed"` 为空；K8s 事件中 Pod 以 `Completed`/`Error: None` 结束（`kubectl describe pod`），Deployment 状态 Healthy。
- 爆炸半径：单个进程/Pod；集群内其他副本继续按速率生产；K8s 滚动更新会先起新 Pod 再终止旧 Pod（默认 `maxUnavailable 25%`，2 副本时先扩再缩）。
- 恢复：无需恢复；若 `events_failed > 0`，说明终止前在途 future 超时（极慢网络或 topic 配额问题），按 §7.8 排查，并在恢复后重跑同一 `run_id`（相同 `order_id`/`event_id`，下游去重）。

> 补充：为什么 Pod 的 `terminationGracePeriodSeconds: 60` 足够？`finally` 中对每个 future 的等待超时是 120 s，但这是“逐个串行 wait”的上限保护；正常情况下 Pub/Sub 发布 RPC 是毫秒级，在途队列最多 `max_outstanding=1000` 条且客户端批量发送，实际排空时间远小于 60 s。若未来把 `max_outstanding` 或 payload 大小大幅提高，应同步增大 `terminationGracePeriodSeconds`。

---

## 12. 数据治理与安全

本章把实例的安全态势与 [docs/security.md](../../../docs/security.md) 对齐，并补充订单场景特有的治理点（PII、保留、删除）。总原则：**托管优先、自托管面最小、最小权限、无静态密钥、不可变制品、敏感信息只经 Secret 注入**。

### 12.1 身份、权限与访问矩阵

```mermaid
flowchart TB
    subgraph ACTORS["身份（全部为 GCP 服务账号 / 无静态密钥）"]
        SA1["lakehouse-streaming<br/>Dataflow worker"]
        SA2["lakehouse-batch<br/>Dataproc Serverless"]
        SA3["lakehouse-orchestrator<br/>Cloud Workflows"]
        SA4["lakehouse-scheduler<br/>Cloud Scheduler"]
        SA5["lakehouse-clickhouse<br/>ClickHouse Pod via WI"]
        SA6["lakehouse-nodes<br/>GKE 节点"]
        SA7["orders-producer<br/>Producer Pod via WI（手工创建）"]
        USR["运维 / BI<br/>人类身份（gcloud 登录 / reader 账号）"]
    end
    subgraph RES["受保护资源"]
        R1["Pub/Sub topic<br/>lakehouse-ENV-events-raw"]
        R2["Pub/Sub subscription<br/>...-events-stream / ...-dlq-sub"]
        R3["GCS 桶<br/>bronze / deadletter / lakehouse / temp"]
        R4["Secret Manager<br/>写入密码 / 只读密码"]
        R5["BigLake REST Catalog<br/>lakehouse"]
        R6["ClickHouse<br/>writer 账号 / reader 账号"]
        R7["Artifact Registry<br/>镜像仓库"]
    end
    SA7 -->|"pubsub.publisher"| R1
    SA1 -->|"pubsub.subscriber / viewer"| R2
    SA1 -->|"storage.objectAdmin"| R3
    SA1 -->|"secretAccessor（仅写入密码）"| R4
    SA1 -->|"dataflow.worker（项目级）"| SA1
    SA2 -->|"dataproc.worker + biglake.editor"| R5
    SA2 -->|"storage.objectAdmin"| R3
    SA3 -->|"dataproc.editor + serviceAccountUser(batch)<br/>storage.objectViewer（读 mainPythonFileUri）"| SA2
    SA4 -->|"workflows.invoker + serviceAccountUser(orchestrator)"| SA3
    SA5 -->|"storage.objectViewer"| R3
    SA6 -->|"artifactregistry.reader"| R7
    USR -->|"reader：只读 profile"| R6
    SA1 -->|"writer 账号"| R6
    SA5 -.->|"make secrets 同步 K8s Secret"| R6
```

完整 IAM 矩阵见 [docs/security.md](../../../docs/security.md) §5，订单实例新增的只有手工账号 `orders-producer`：

| 主体 | 角色 | 范围 | 为什么最小 |
| --- | --- | --- | --- |
| `lakehouse-streaming` | `dataflow.worker`、`pubsub.subscriber`、`pubsub.viewer`、桶 `storage.objectAdmin`、写入密码 `secretAccessor` | 项目 + lake 桶 + 单个 secret | 不能读只读密码、不能写 Iceberg 元数据、不能改 IAM |
| `lakehouse-batch` | `dataproc.worker`、`biglake.editor`、桶 `storage.objectAdmin` | 项目 + lake 桶 | 不能读 Secret、不能发布 Pub/Sub；只能跑 Spark 与读写湖表 |
| `lakehouse-orchestrator` | `dataproc.editor`、桶 `storage.objectViewer`、对 `lakehouse-batch` 的 `serviceAccountUser` | 项目 + lake 桶 | 只提交与轮询作业，不能读数据文件内容（仅校验 URI） |
| `lakehouse-scheduler` | `workflows.invoker`、对 `lakehouse-orchestrator` 的 `serviceAccountUser` | 项目 | 只触发工作流 |
| `lakehouse-clickhouse` | 桶 `storage.objectViewer`、KSA `lakehouse/clickhouse` 的 `workloadIdentityUser` | lake 桶 | Pod 几乎不需要 GCP 权限 |
| `lakehouse-nodes` | `logging.logWriter`、`monitoring.metricWriter`、`monitoring.viewer`、`stackdriver.resourceMetadata.writer`、`artifactregistry.reader` | 项目 | 节点只负责日志/指标/拉镜像 |
| `orders-producer`（手工） | `roles/pubsub.publisher`、KSA `lakehouse/orders-producer` 的 `workloadIdentityUser` | 项目 + 该 KSA | 只能向 topic 发布；不读订阅、不读 Secret、不写 GCS |
| 人类运维 / BI | 运维用 IAM + `lakehouse` 写入账号（仅运维）；BI 用 `reader`（`readonly=1`） | — | 读写分离；`reader` 无法 INSERT/DDL |

### 12.2 读写分离与密钥治理

- **ClickHouse 两套账号**：`lakehouse`（默认 profile，可写，供 Dataflow 与 DDL 运维）与 `reader`（`<readonly>1</readonly>` profile，只读，供 BI、看板与 `verify_e2e.sh`）。密码分别存于 Secret Manager `lakehouse-<env>-clickhouse-password` 与 `lakehouse-<env>-clickhouse-reader-password`；Chart 用 `CH_WRITER_PASSWORD` / `CH_READER_PASSWORD` 从 K8s Secret `clickhouse-credentials` 注入环境变量，`users-lakehouse.xml` 只含 `<password from_env="...">`，镜像自带的 `default` 用户被锁定到 `127.0.0.1/::1`。
- **Dataflow 只读写入密码**：`ClickHouseWriter.setup()` 在 worker 启动时读取 `projects/<project>/secrets/<secret>/versions/latest`；只有 `lakehouse-streaming` 拥有该 secret 的 `secretAccessor`（`infra/iam.tf` 的 `streaming_clickhouse_password`）。
- **`make secrets`** 把密码从 Secret Manager 同步到 K8s Secret；Chart 与 values 中**从不出现明文密码**。`verify_e2e.sh` 直接 `gcloud secrets versions access` 取只读密码，不落盘。
- **轮换**：按 [docs/operations.md](../../../docs/operations.md) §5 与 §11.6；新增版本而非覆盖，验证后 `disable` 旧版本，保留回滚能力。
- **日志脱敏**：Producer 的日志只打印 `event_type`、模糊化错误信息与汇总计数，不打印 payload；`verify_e2e.sh` 只输出聚合数字；Dataflow 死信文件会保留原始消息前 2000 字符，其中包含 `order_id`/`user_id`（见 §12.3）。

### 12.3 PII、敏感数据与保留策略

| 字段 | 敏感级别 | 说明 | 治理措施（现状 / 建议） |
| --- | --- | --- | --- |
| `user_id`（`usr-000001` 形式） | 伪匿名标识 | 不含邮箱/手机/姓名；Producer 在 `1..199999` 范围内随机生成 | 现状：仅伪匿名 ID，无直接 PII。建议：若接入真实用户体系，使用**不可逆哈希/令牌化**（如 HMAC-SHA256 盐值或数据仓库专用 surrogate key），原始身份留在业务库；在 gold 中只保留 `unique_buyers` 聚合，不落明细 |
| `order_id` | 业务标识（低敏） | 可用于关联订单，但不应单独作为个人数据 | 现状：保留在 bronze/ClickHouse/silver；访问控制按账号分离 |
| `amount_cents` / `country` / `channel` | 业务数据（低敏） | 可构成商业敏感信息 | 现状：仅 VPC 内可达（ClickHouse 不暴露公网、GCS PAP enforced） |
| `payload` 全文 | 可能含扩展 PII | 本实例 payload 仅订单字段；若未来加入地址/邮箱/手机，则成为 PII | 建议：契约评审把关新增字段；`ParseFn` 增加 PII 字段剥离或掩码（扩展）；死信文件设置更短的生命周期规则（当前无单独生命周期，随桶规则；建议为 `deadletter/` 增加 7–30 天删除规则）；访问死信需要排障工单 |
| ClickHouse `lakehouse.events` | 含 payload | 90 天 TTL（`events_local`） | 现状：热数据 90 天。派生表无 TTL（§4.6），建议补 180 天 TTL |
| GCS bronze | 含 payload | 生命周期 30 天 Nearline / 90 天 Coldline，版本化保留 3 个非当前版本 | 现状：长期保留（事实源）。若合规要求最长保留期，可增加 `age + Delete` 规则（需先确认回灌需求，例如 13 个月/3 年） |
| Iceberg silver / gold | 含 payload / 聚合 | silver 长期；gold 仅聚合 | 现状：快照保留 7 天/5 个。建议：gold 不含个人明细，可作为长期保留的合规分析资产 |
| **数据主体删除请求（如 GDPR/CCPA）** | — | 跨 bronze、ClickHouse、silver（及快照）删除某个 `user_id` 的所有记录 | 现状未内置。建议流程：① 在业务侧先解除 `user_id` 到自然人的映射（假名化即失去关联能力，很多场景下比重写数据湖更现实且符合“最小化”原则）；② 如必须物理删除：Iceberg 用 `DELETE FROM lakehouse.silver.events WHERE payload LIKE '%usr-xxxxxx%'`（或先加 `user_id` 列再按列删除，copy-on-write 重写受影响分区，之后 `expire_snapshots` 清掉旧快照）；ClickHouse 用 `ALTER TABLE ... DELETE WHERE ...`（mutation，代价高）或等待 TTL；bronze 需按对象重写或接受冷数据留存；③ 记录删除工单与执行证据 |

### 12.4 网络隔离（回顾与增量）

| 层 | 现状（本仓库） | 对订单实例的含义 |
| --- | --- | --- |
| GKE | 私有节点、私有控制面网段 `172.16.0.0/28`、`master_authorized_cidrs` 白名单（生产务必收紧）、Dataplane V2 原生 NetworkPolicy、Shielded VM、COS_CONTAINERD、维护窗口 | 攻击面主要是通过 `kubectl exec` 或 BI 查询入口进入 ClickHouse |
| ClickHouse | Internal LoadBalancer（非公网）；NetworkPolicy 仅允许同实例组件与 `10.0.0.0/8`；生产 overlay `loadBalancerSourceRanges: 10.0.0.0/8`；默认用户仅本机 | Dataflow worker 在 `10.10.0.0/20` 子网，可访问；外部无法直达 |
| GCS | Uniform Bucket-Level Access、Public Access Prevention enforced、版本化、生命周期 | 桶名与项目绑定，无公共读 |
| Pub/Sub | 订阅 DLQ 策略（5 次）、重试退避 1–60 s、保留 7 天 | 伪匿名事件，保留 7 天 |
| **缺口（已知）** | ClickHouse 在 VPC 内明文传输（无 TLS）；`reader`/`lakehouse` 用户 `<networks><ip>::/0</ip>`（任何能到 8123 的来源都可以尝试登录，靠密码与 NetworkPolicy 兜底） | 跨 VPC/混合云接入前必须加 TLS（`<tcp_port_secure>`/HTTPS）或 Private Service Connect；可把 user network 收敛为 `10.0.0.0/8`（扩展项） |
| Producer 出站 | 经 Cloud NAT 访问 Artifact Registry / Pub/Sub 私有路径 | 建议补 NetworkPolicy 只允许 DNS 与 Google API 网段（扩展项） |

### 12.5 镜像与依赖供应链（订单实例相关）

| 制品 | 现状 | 生产要求 | 检查手段 |
| --- | --- | --- | --- |
| ClickHouse 镜像 | 官方 `clickhouse/clickhouse-server:26.3`、`clickhouse/clickhouse-keeper:26.3`，`make pin-images` 写回 digest | 同步到 Artifact Registry → Artifact Analysis 扫描 → 无高危后上线 → 可接 Binary Authorization | `scripts/check-images.py`、CI `lint` |
| Producer 镜像 | `python:3.12-slim-bookworm` + `order_event_producer.py` + `google-cloud-pubsub==2.44.1`；镜像内以 uid 10001 运行 | 基础镜像固定 digest；`pip-compile --generate-hashes` 锁哈希；推送 Artifact Registry 并扫描；manifest 用 digest 引用 | `gcloud artifacts docker images scan`、`list-vulnerabilities` |
| Streaming 依赖 | `apache-beam[gcp]==2.78.0`、`clickhouse-connect==1.14.0` 精确版本 | CI `pip-audit` 门禁；可逐步改用哈希锁 | `make cve`、`.github/workflows/ci.yml` |
| Iceberg jars | `infra/variables.tf` 与 `Makefile` 集中固定 `iceberg-spark-runtime-4.0_2.13:1.10.1`、`iceberg-gcp-bundle:1.10.1` | 升级前跑 `batch-run` 与 `gold-run` 验证 | 人工评审 + CI `terraform validate` |
| 自身代码 | `transforms.py` 纯标准库、18 个转换相关单测（含 `test_order_producer.py` 共 30 个用例） | 依赖/Dockerfile/Chart 变更需 Code Owner 评审 | `make test` |

### 12.6 审计与平台级增强

- **Cloud Audit Logs**：管理操作（创建资源、修改 IAM、发布 Secret 版本）默认记录；数据访问日志（GCS Data Access、BigLake/BigQuery Data Access）默认可能未开启，合规要求下需主动开启（[docs/security.md](../../../docs/security.md) §6）。
- **CMEK**：GCS 桶、Secret Manager、GKE 节点盘、ClickHouse PVC（经 StorageClass）可接 Cloud KMS；需给 GCS/Compute 服务代理 `roles/cloudkms.cryptoKeyEncrypterDecrypter`。
- **VPC Service Controls**：把 GCS、BigLake、Pub/Sub、Dataflow、Artifact Registry 纳入服务边界，防止数据外泄。
- **Terraform 执行身份**：生产建议为 Terraform 执行者使用单独的项目/文件夹级 IAM 与审批流程，避免用 Owner 长期持有；state 迁移到 GCS 远端并启用版本化（`infra/backend.tf.example`）。

### 12.7 安全检查清单（订单实例上线前）

- [ ] `orders-producer` GSA 只授予 `roles/pubsub.publisher`，WI 绑定到 `lakehouse/orders-producer`；无 JSON key 文件
- [ ] Producer 镜像固定 digest、已扫描、manifest 中无 `PROJECT_ID` 占位符、无 `:latest`、已移除示例中的真实项目 ID
- [ ] `charts/clickhouse/values.yaml` digest 已提交且 `REQUIRE_DIGEST=1 python scripts/check-images.py ...` 通过
- [ ] 生产 `deletion_protection=true`、`master_authorized_cidrs` 收敛、`alert_notification_channel_ids` 已配置
- [ ] ClickHouse 生产 overlay 已启用（2×2 + Keeper 3 + PDB + PodMonitoring + `loadBalancerSourceRanges`）
- [ ] `clickhouse-credentials` 仅存在于 `lakehouse` 命名空间；仓库与 Git 历史中无明文密码
- [ ] 校验脚本与 BI 只用 `reader` 账号；写入密码仅授予 `lakehouse-streaming` 读取
- [ ] 死信文件与 `deadletter/` 前缀有明确的保留期与访问流程（建议补生命周期规则）
- [ ] 已执行过 §11 至少 D1、D2、D4、D6 演练并记录结果

---

## 13. 演进路线与专家思考

真实生产永远不会停在“课程跑通”的那一刻。以下按主题给出演进方向与架构判断；每一项都说明“触发条件、方案、代价、与本实例的衔接点”。

```mermaid
flowchart LR
    A["当前形态<br/>2 国/渠道 gold, 单币种 USD,<br/>单区域, 手动 gold-run"] --> B["短期<br/>gold 定时化 + 告警补齐<br/>TTL/分区清理<br/>死信生命周期"]
    B --> C["中期<br/>多币种 FX 折算<br/>多 shard 对齐分片键<br/>CDC 接入 + 实时 JOIN<br/>gold→ClickHouse 回流"]
    C --> D["长期<br/>多区域 DR / 双活<br/>Schema Registry + 数据契约<br/>湖仓一体 BI 语义层<br/>成本优化与分层"]
    D --> E["再评估架构<br/>是否仍用 Dataflow/ClickHouse/<br/>Lakehouse 还是切换组件"]
```

### 13.1 多币种与汇率折算（FX）

现状：`currency` 固定 `USD`，所有聚合直接汇总 `amount_cents`。真实跨境电商需要多币种：

- **方案**：事件保留原币种 `currency` 与原始金额 `amount_cents`；在看板/gold 层增加“折算美元”字段，汇率来自独立汇率表（每日或实时）。折算口径分为“交易日汇率（event-time rate）”与“结算汇率（settlement rate）”，财务对账通常用后者。
- **落地位置**：
  - ClickHouse：可建 `fx_rates` 小表（`currency, rate_date, rate_to_usd`）并用 `JOIN` 或 better：在 MV 里用“当时汇率”写入 `amount_usd_cents`（若汇率有历史版本变化则回刷困难）；GMV 查询用 `sum(amount_cents * rate)` 或预折算列。
  - gold：在聚合前 join 汇率维表，按 `metric_date` 选“当日汇率”；gold 表增加 `fx_rate_version` 与 `paid_amount_usd_cents`、`refund_amount_usd_cents`，保证可追溯。
  - 如果汇率事后修正，必须重算区间内 gold 分区（回刷）与 ClickHouse 历史（有 90 天 TTL 限制，历史以 gold 为准）。
- **代价**：汇率数据成为新的依赖（迟到/缺失汇率时要兜底？）、跨层对账口径增加、回刷复杂度上升。
- **判断**：若业务只做 USD 结算且多币种仅用于展示，可在 BI 层折算；若多币种是常态且财务口径要求严格，必须在数据层固化汇率版本。

### 13.2 Exactly-Once 的代价与务实选择

当前链路是 **at-least-once + 幂等去重**，而不是端到端 exactly-once：

| 链路环节 | 现状 | 若追求 exactly-once 需要做什么 | 代价 |
| --- | --- | --- | --- |
| 发布端 | 客户端重试可能重复，靠下游幂等 | Pub/Sub 没有发布端事务；可用唯一 `event_id` 由下游幂等 | 已在契约里解决 |
| Pub/Sub → Dataflow | at-least-once；bundle 重试 | Pub/Sub exactly-once 订阅（`enable_exactly_once_delivery`）+ Dataflow 支持（新版本有部分能力），但仍不是跨整个管道的原子保证 | 吞吐/延迟下降、配额与版本限制；对 ClickHouse/Pub/Sub 外部系统不构成事务 |
| Dataflow → GCS bronze | 可能重复/重叠文件 | 无事务；批处理去重吸收 | 已解决 |
| Dataflow → ClickHouse | 可能重复插入 | `ReplacingMergeTree` + `FINAL`；若用 ClickHouse 去重表（`insert_deduplication_token`）可进一步减少重复 part | 仍然只是“幂等” |
| bronze → Iceberg silver | MERGE 幂等 | Iceberg 快照隔离 + MERGE；若源端与目标端解耦，仍是至少一次 | 已解决 |
| silver → gold | MERGE 幂等 | 同上 | 已解决 |
| **端到端** | 每一步都是 at-least-once + 幂等，效果等价于 exactly-once 的**结果** | 真正的端到端事务在跨引擎时几乎不可得 | 结论：用幂等换“结果正确”是务实共识 |

**专家判断**：本实例选择“至少一次 + 每层幂等”而非“强行 exactly-once”的原因：① 跨 Pub/Sub、GCS、ClickHouse、Iceberg 多引擎，分布式事务成本极高且脆；② 幂等键（`event_id`、`order_id`）天然存在且业务唯一；③ 事故恢复时重放能力比“不重复”更重要。代价是查询侧要 `FINAL`、派生表要有版本列、回刷必须幂等，这些已经在设计中体现。

### 13.3 实时 JOIN 与 CDC

- **当前不用 JOIN 的原因**：订单事件自带 `country/channel/amount` 等维度（事件即宽表），ClickHouse 的分布式 JOIN 昂贵且跨 shard 网络放大。订单实例的 `orders` 与 `order_paid` 都冗余了维度列。
- **何时需要 JOIN**：① 用户维度（等级、地区、历史消费）来自业务库，需实时补充；② 商品/类目维度需从 MySQL/PostgreSQL 同步；③ 实时“订单 + 支付 + 履约”多流对账。
- **方案**：
  - 维表同步：Debezium/Datastream 把上游 CDC 写入 Pub/Sub 或 BigQuery；小维表可常驻 ClickHouse `Dictionary` 或定期全量覆盖的 `ReplacingMergeTree`；避免实时 JOIN 大表，改为在写入前做“流式维表查找”（Beam `DoFn` 查字典/缓存）或在 silver→gold 批处理中 JOIN。
  - 事实关联：流到流 JOIN 在 Beam 中成本高（状态保留、窗口对齐）；优先“把事实写宽”，或用 Iceberg silver + 批处理 JOIN 后回流 ClickHouse。
- **与本实例衔接**：`mv_events_to_orders` 已经在事件层做了“解析宽化”；要接入 CDC 只需新增事件类型或新 topic，由独立管道写入 ClickHouse 维表，再在查询或 MV 中 join。

### 13.4 迟到数据、窗口关闭后的退款

- **迟到数据**：现状 ClickHouse 以 event-time 为版本，迟到事件会被正确吸收（晚到的 `order_refunded` 会覆盖 `delivered` 成为最新状态）；gold 以 `--date` 归属事件发生日，次日 02:15 批处理有 24 小时 lookback，能覆盖多数迟到；极端迟到（>24 小时）需 `--lookback-hours` 调大或人工回刷。
- **窗口关闭后的退款**：gold 指标按事件发生日归属：12 月 20 日签收、12 月 25 日退款的订单，`orders_delivered` 落在 12-20，`orders_refunded` 与 `refund_amount_cents` 落在 12-25。这符合“按事件日”口径，但财务往往需要“按订单创建日”的净额视图。演进方案：
  - gold 增加第二张表 `daily_order_cohort`（按 `order_created_date` 归集后续支付/退款），或在 gold 表增加 `metrics_version` 并支持“重述（restatement）”：当迟到的历史事件到达时，对受影响日期自动重算并保留 `updated_at`/版本。
  - 对“跨日退款”的对账要明确口径文档（否则 ClickHouse 滑动窗口与 gold 事件日口径必然看起来“不一致”）。
- **水位线与 late data（流侧）**：Dataflow 窗口默认丢弃/忽略迟于 watermark 的元素？本管道不聚合事件语义，窗口只是文件/批次组织方式；迟到事件不会被丢弃（对 Pub/Sub 源，watermark 基于 publish time，元素仍会被处理并落入其窗口，只是触发时机可能晚；最终写入 bronze 与 ClickHouse 不丢）。这一点与“带业务聚合的流式管道”有本质区别：本实例的聚合发生在查询时（ClickHouse）与批处理时（gold），而不是流式窗口内。

### 13.5 多区域与容灾（DR）

| 层级 | 现状 | 演进（RTO/RPO 目标） |
| --- | --- | --- |
| 区域 | 单区域（`asia-east1`）、GKE 单可用区（`zone`） | 多区域主动-被动：Pub/Sub 无跨区域复制（可考虑多区域 topic/双写），GCS 可用双区域/多区域桶或跨区域复制（`gsutil`/Storage Transfer）；ClickHouse 跨区域复制（remote_servers 加远端副本，延迟高、写入需本地优先）或把 ClickHouse 定位为“可重建缓存”，DR 只保 bronze + Iceberg |
| 数据真相层 | bronze（GCS 版本化）+ Iceberg（快照） | GCS 开启跨区域复制或双区域桶；BigLake catalog 元数据由 Google 托管；定期演练从 bronze 重建 ClickHouse |
| 计算 | Dataflow/ Dataproc 在单区域 | 区域故障时在备用区域重新提交（代码在 GCS、jar 可从公网/Maven 拉取；Dataflow 作业不可跨区域迁移） |
| 目标 | — | 建议先定义 RTO/RPO：如 RPO ≈ 0（bronze 跨区域复制，Pub/Sub 保留 7 天），RTO ≤ 2 h（重建 ClickHouse 从 bronze 回灌、重提流式作业、Dataflow 冷启动） |
| 成本 | 单区域 | 跨区域复制流量费 + 备用区常驻资源；常见做法是“暖备”：备用区只保留基础设施与模板，平时不常驻 ClickHouse 第二套 |

### 13.6 Iceberg gold → ClickHouse 反向同步（回流）

**为什么需要**：gold 是每日批处理结果，BI 若希望用同一 ClickHouse 查询引擎同时看实时指标与历史 gold，可以把 gold 表（每日 ≤15 行，极小）同步回 ClickHouse。

- **方案 A（推荐，简单）**：gold 作业结束时，从 Spark 直接通过 ClickHouse HTTP 接口写入 `lakehouse.gold_daily_order_metrics`（`ReplacingMergeTree` 版本列 `updated_at`，`PARTITION BY toYYYYMM(metric_date)`）；需要 ClickHouse 写入密码的访问方式（Spark 读 Secret Manager 或用临时凭据）——增加权限面与耦合。
- **方案 B**：Cloud Workflows 在 gold 作业成功后追加一步 `gcloud`/HTTP 调用触发一个小型 Dataflow/Cloud Run 作业，从 Iceberg 读 gold 分区写入 ClickHouse。
- **方案 C**：用 ClickHouse `s3` 表函数 + GCS S3 互操作 HMAC 直接读取 Iceberg 的 Parquet 文件（注意 Iceberg 表不是普通目录，需要按快照文件列表读取；对 gold 这种小表可接受）。
- **取舍**：数据量小、延迟不是关键，方案 A/B 都可行；核心是**幂等**（按 `metric_date` 主键 `ReplacingMergeTree`）与**权限最小化**（给回流作业单独账号，仅写一张表）。若只做展示，BI 直连 Iceberg（Trino/Spark/BigQuery 外部表）也能避免回流。

### 13.7 BI 与语义层

- 现状：看板直接用 `reader` 账号查 ClickHouse（`002_dashboard_queries.sql`）。适用小团队、低并发。
- 演进：① 指标层：把 GMV、漏斗、客单价等口径固化为视图/物化视图或语义层（dbt/MetricFlow/Superset 数据集），避免每个看板各写一遍 SQL（口径漂移是比延迟更大的风险）；② 缓存与预聚合：高频看板用 ClickHouse 物化视图或 `AggregatingMergeTree` 汇总表（如 1 分钟粒度按国家/渠道），把 5 分钟 GMV 从扫描原始支付事实降为查汇总；③ 资源隔离：给 BI 单独的 ClickHouse 副本/用户 profile 与 `max_execution_time`、`max_memory_usage` 限额，避免慢查询拖垮写入节点；④ 离线与实时分层：实时看板看 ClickHouse（近 90 天），历史趋势看 Iceberg gold（长期）。
- **反模式**：让 BI 直接查 `lakehouse.events FINAL` 做大范围扫描；在 ClickHouse 上建大量跨 shard JOIN 视图。

### 13.8 Schema Registry、数据契约与表结构演进

- **现状**：事件契约靠文档 + `transforms.py` 校验 + 单测保障；`event_id/event_type/ts/source/payload` 是稳定外层，`payload` 是自由 JSON（gold 用显式 `StructType` 约束）。
- **风险**：上游新增/重命名 payload 字段时，下游 ClickHouse `JSONExtract*` 静默返回空值/0，gold 的 `from_json` 返回 null（被 `order_id isNotNull` 过滤），错误不会大声报出来。
- **演进**：
  1. **Pub/Sub Schema**：为 topic 绑定 Avro/Protobuf schema（Pub/Sub 支持），在发布端与订阅端强制校验；外层 5 字段 + `payload` 用 `string` 或结构化 schema（视是否允许自由扩展）。
  2. **契约测试**：CI 中对事件样例做 schema 校验与“字段兼容性”（新增可选字段允许，删除/改类型禁止）；在 `ParseFn` 增加订单业务校验（`order_id` 非空、`amount_cents > 0`、`version >= 1`、`status` 合法），把脏数据挡在 bronze/ClickHouse 之前。
  3. **表结构演进**：ClickHouse 加列用 `ALTER TABLE ... ADD COLUMN IF NOT EXISTS ... ON CLUSTER`（向后兼容）；Iceberg 用 `ALTER TABLE ... ADD COLUMN` / `ADD PARTITION FIELD`（format-version 2 支持），gold schema 变更时同步更新 `ORDER_PAYLOAD_SCHEMA` 与 `ensure_gold_table`；采用“新增列、不删列、不改语义”的演化策略，必要时用版本字段（`schema_version` in payload）区分。
  4. **数据契约所有权**：契约文档放入仓库（如本课程 §3.1），Producer 团队与平台团队共同评审；变更走 PR + 兼容性检查。

### 13.9 成本优化清单

| 手段 | 预期节省 | 风险 | 适用条件 |
| --- | --- | --- | --- |
| GKE 通用池 Spot（已默认） | 通用池节点 60–80% | Spot 被抢占导致 Pod 重启 | 无状态负载（Producer、辅助工具） |
| Commit 使用折扣 / CUD（承诺 1–3 年） | ClickHouse 节点池 20–40% | 锁定用量 | 长期稳定负载 |
| ClickHouse 合理机型与副本数 | 按需 | 降副本降低 HA | 可用性要求较低的报表环境可 1 副本 + 从 bronze 回灌 |
| `server.service.type: ClusterIP`（仅集群内访问） | 省去 Internal LB ≈ $18/月 | Dataflow worker 无法访问（同 VPC 但非集群内） | 若确认写入/查询都在集群内（例如改用 ClickHouse 暴露的其他通道）或已有网关代理；**本实例 Dataflow 需要 ILB，不能直接改**，除非改用 VPC 内其他接入方式 |
| 降低 Dataflow `STREAM_MAX_WORKERS` | 按 worker 数线性 | 峰值积压/延迟 | 流量可预测、负载平坦 |
| 缩短 ClickHouse 热数据保留 | 线性 | 失去在线历史查询能力 | 历史分析由 gold 承担 |
| GCS 生命周期（已默认 30/90 天降冷） | 存储费降低（STANDARD→Nearline 约 50%、→Coldline 约 80%） | 取回费与最低存储期；回灌/重算变贵 | 冷数据访问频率低 |
| 减少 Iceberg 快照保留 / 定期维护 | 存储与元数据成本 | 时间旅行窗口变短 | 已由每周维护管理 |
| 非生产环境 `make tf-destroy` | 全部计算费用 | 数据桶不删（`force_destroy=false`） | 开发/演示环境 |
| 把“实时看板”下沉为分钟级微批 | Dataflow 可改有界/微批架构；或把 ClickHouse 换成 BigQuery/StarRocks 等托管引擎 | 失去秒级/低延迟、增加迁移成本 | 业务确认秒级不是刚需时 |

### 13.10 何时应该换架构（专家判断）

| 信号 | 说明 | 替代方向 |
| --- | --- | --- |
| 事件量 < 1,000/s 且不需要窗口聚合 | Dataflow 的托管成本与冷启动可能大于收益 | Cloud Run 消费者 + ClickHouse（直接 HTTP 写入）+ 相同的 `ReplacingMergeTree` 幂等层；或 Pub/Sub 推送订阅到 Cloud Run |
| 只需要原始落地，不做实时服务 | 不需要 ClickHouse | Pub/Sub → BigQuery 订阅 / Cloud Storage 订阅；或 Pub/Sub → GCS + BigQuery 外部表 |
| 90 天以上的明细实时查询成为刚需 | ClickHouse TTL 限制了历史 | 扩大保留 + 按季归档；或 Iceberg + Trino/StarRocks/Dremel 等湖仓查询引擎；ClickHouse 侧用冷热分层（S3/GCS 磁盘） |
| 跨区域强一致/双活 | 单区域架构无法满足 RPO≈0 | 多区域 GCS 桶 + 多区域 Iceberg catalog + 独立区域重建方案；或迁移到 BigQuery 多区域 |
| 团队无 GKE/ClickHouse 运维能力 | 自托管面只有 ClickHouse，但仍需 Keeper/复制/合并/备份运维 | BigQuery + Pub/Sub + Dataflow 的全托管方案（放弃秒级自定义查询与成本结构） |
| 成本主要由 ClickHouse 节点驱动且查询模式固定 | 自托管节点利用率低 | 评估托管 ClickHouse（ClickHouse Cloud 等）或按查询量计费的托管 SQL 引擎 |

> 架构没有“永远正确”的答案；本仓库的设计取舍是：**用最少的自托管组件（仅 ClickHouse）换取秒级查询与 GCS/Iceberg 长期低成本**，适合中等规模（百万级订单/日、几十到几千 events/s）、需要实时看板 + 低成本湖存储的团队。当规模、合规或团队能力超出这个区间时，应按上表重新评估。

---

## 14. 实验手册、自测、速查与官方链接

### 14.1 Labs（6 个，含检查点）

> 所有 Lab 假设 §0.3 的环境变量已导出、底座已按 §7.3 部署完成。

#### Lab 1：本地单测与契约验证（无需 GCP）

```bash
make test 2>&1 | tail -n 15
# 只跑与订单实例相关的两个测试文件
python -m unittest tests.test_order_producer tests.test_transforms -v
# 手工生成一单，观察事件结构与版本
python - <<'PY'
import random, json, sys
sys.path.insert(0, "examples/orders-realtime/producer")
from order_event_producer import plan_order
plan = plan_order(random.Random(42), seq=1, run_id="lab", refund_rate=1.0, cancel_rate=0.0)
print(json.dumps([ {k: e[k] for k in ("event_id","event_type","ts")} for e in plan.events ], indent=2))
PY
```

**检查点**：① `make test` 全部通过（30 个用例）；② 生成的 4 个事件 `version` 为 1/2/3/4，`event_id` 以 `ord-lab-00000001:` 开头并以 `:version` 结尾；③ 能说出为什么 `refund_rate=1.0, cancel_rate=0.0` 时恰好 4 个事件。

#### Lab 2：建表与只读查询

```bash
make e2e-schema
export CH_READER_PW="$(gcloud secrets versions access latest --secret lakehouse-${ENVIRONMENT}-clickhouse-reader-password --project "$PROJECT_ID")"
ch_reader "SHOW TABLES FROM lakehouse"
ch_reader "SELECT engine, name FROM system.tables WHERE database='lakehouse' AND name IN ('events','events_local','orders','orders_local','order_paid','order_paid_local','mv_events_to_orders','mv_events_to_order_paid') ORDER BY name"
# 验证只读账号不能写入（预期报错 READONLY）
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client --user reader --password "$CH_READER_PW" \
  --query "CREATE TABLE lakehouse.should_fail (x UInt8) ENGINE = Memory" || echo "reader 被正确拒绝写入"
```

**检查点**：① 能列出 8 个对象；② `orders_local`/`order_paid_local` 为 `ReplicatedReplacingMergeTree`，`orders`/`order_paid` 为 `Distributed`；③ `reader` 的写入被拒绝。

#### Lab 3：生产 → 秒级校验 → 手工看板

```bash
make e2e-produce E2E_ORDERS=500 E2E_RATE=250
make e2e-verify E2E_ARGS="--wait"
# 手工执行 002 中的查询 1/2/3/6
ch_reader "SELECT country, uniqExact(order_id) AS paid_orders, sum(amount_cents)/100.0 AS gmv_usd FROM lakehouse.order_paid FINAL WHERE paid_at >= now64(3) - INTERVAL 5 MINUTE GROUP BY country ORDER BY gmv_usd DESC"
ch_reader "SELECT status, count() AS orders FROM lakehouse.orders FINAL GROUP BY status ORDER BY orders DESC"
ch_reader "SELECT countIf(amount_cents = 0) FROM lakehouse.orders FINAL WHERE status IN ('paid','delivered','refunded')"
```

**检查点**：① Producer 摘要 `orders=500`、`events_failed=0`；② `verify` 输出 `E2E VERIFY PASSED`；③ 状态分布中 `created` 行数 ≤ 500 且终态（delivered/refunded/cancelled）合计约等于 500；④ 零金额结果为 `0`；⑤ 能解释为什么 `SUM(orders by status)` 可能略大于 500（状态表一行一单，理论上应等于 500；若不等，排查 `orders FINAL` 与 `uniqExact(order_id)`，并思考 §4.3 的跨 shard 边界）。

#### Lab 4：离线 Gold 与幂等重跑

```bash
sleep 90 && make batch-run          # bronze → silver
make gold-run                        # silver → gold（当天）
# 再跑一次，观察幂等
make gold-run
# 查看最近工作流执行与 batch 列表
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=5
gcloud dataproc batches list --region="$REGION" --limit=5
```

**检查点**：① `batch-run` 成功且日志 `lookback files: N`（N>0）；② `gold-run` 的 driver 日志两次输出的 `rows_for_date` 与 `orders_paid`、`paid_amount_cents` 完全相同，仅 `updated_at` 变化（可在 BI/Spark 查 gold 表确认）；③ 尝试把一个没有数据的日期跑 gold：`GOLD_DATE=2020-01-01 make gold-run`，预期失败并提示 `--allow-empty`（演练后可忽略该失败执行）；④ 能解释为什么 `e2e-run` 里需要在 `batch-run` 前等待约 90 s（Dataflow 60 s 窗口落盘 bronze），以及生产环境每日 02:15 的定时批处理如何让次日 gold 有数据。

#### Lab 5：故障注入（选做，仅 dev）

按 §11 执行 D1（坏消息）与 D2（drain/重启），并任选 D3 或 D6：

```bash
# D1 精简版：发一条坏 JSON，等窗口后确认进入 GCS 死信
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" --message='{bad-json'
sleep 70
gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 3
# D2 精简版：drain → 重提 → 校验
JOB_ID="$(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)' | head -n 1)"
gcloud dataflow jobs drain "$JOB_ID" --region="$REGION" && make stream-deploy
make e2e-verify E2E_ARGS="--wait"
```

**检查点**：① 死信文件包含 `error` 与截断的 `raw`；② drain 后作业状态为 `DRAINED`，重提后新作业 `Running`；③ `verify` 通过且基线订单数没有减少；④ 能说出为什么坏 JSON 不会触发 Pub/Sub DLQ（因为被 ack 了）。

#### Lab 6：生产级 Producer 在 GKE（选做）

按 §8 完成 GSA + WI + 镜像构建推送 + 应用 manifest（替换占位符与 digest），然后：

```bash
kubectl -n lakehouse get pods -l app.kubernetes.io/name=orders-producer -o wide
kubectl -n lakehouse logs -l app.kubernetes.io/name=orders-producer --tail=10
# 让 Producer 跑 1–2 分钟后观察 ClickHouse 实时吞吐（002 查询 4）
ch_reader "SELECT toStartOfMinute(ts) AS minute, count() AS events FROM lakehouse.events FINAL WHERE ts >= now64(3) - INTERVAL 10 MINUTE GROUP BY minute ORDER BY minute DESC"
# 滚动重启（验证优雅退出）
kubectl -n lakehouse rollout restart deployment/orders-producer
kubectl -n lakehouse rollout status deployment/orders-producer --timeout=120s
kubectl -n lakehouse logs -l app.kubernetes.io/name=orders-producer --tail=50 | grep -E "received signal|waiting for in-flight|publish failed" || true
# 演练后缩容到 0 避免持续计费/写数据
kubectl -n lakehouse scale deployment/orders-producer --replicas=0
```

**检查点**：① 2 个 Pod 均 `Running`，日志无 `publish failed`；② 最近分钟事件数约 2 × 100 单/s × 3.03 ≈ 600 events/s 量级；③ 滚动重启日志出现 `received signal=15` 与 `waiting for in-flight`，无失败发布；④ 能说出 Producer 为什么不需要 `imagePullSecrets`（节点 SA 有 `artifactregistry.reader`）。

### 14.2 自测题（含答案）

**Q1：订单实例中 `events_local`、`orders_local`、`order_paid_local` 三张表各自按什么键去重、版本列是什么？为什么不同？**

A：`events_local` 按 `(event_type, ts, event_id)` 去重，版本列 `ingested_at`（重复事件的业务内容相同，取最后写入即可）；`orders_local` 按 `order_id` 去重，版本列 `updated_at`（= 事件 `ts`），因为同一订单有多个版本且必须保留事件时间最新的状态；`order_paid_local` 按 `event_id` 去重，版本列 `ingested_at`，因为支付事件是“事件粒度事实”，同一 `event_id` 重复内容一致。差异根源：状态表需要“按业务键取最新事件时间”，事实表只需“按事件键去重”。

**Q2：为什么 `orders_local` 分区用 `created_at` 而不是 `updated_at`？**

A：`ReplacingMergeTree` 只会在同一分区内去重。如果按 `updated_at`（事件时间）分区，同一订单 23:59 创建、次日 00:01 支付会落进不同月度/日度分区，`FINAL` 无法合并，订单会出现两行（旧状态与新状态并存）。`created_at` 在同一订单的所有事件中恒定（`created_at_ms` 来自 `order_created`），因此订单的全部状态永远在同一分区，合并与 `FINAL` 才能正确取最新。

**Q3：物化视图为什么挂在 `events_local` 上并写入 `orders_local`，而不是读 `lakehouse.events` 分布式表？**

A：`lakehouse.events` 是 Distributed 表，读它会扇出到所有 shard 并在每个 shard 触发 MV，造成重复写入与写入放大（反模式）。挂在本地表 `events_local` 上，Dataflow 写入 Distributed 后被转发到某个 shard 的本地表，在该 shard 触发 MV 并写入本地 `orders_local`，全程同 shard 完成，无跨分片写放大。

**Q4：`FINAL` 的语义与代价是什么？在 2 shard 生产拓扑下对 `orders FINAL` 做 `countIf(status='paid')` 有什么风险？**

A：`FINAL` 在查询时按排序键保留版本列最大的行，消除后台合并未完成造成的多版本与重复；代价是要读取被遮蔽的旧行，扫描量大时 CPU/内存显著上升。风险：`Distributed` 表的 `FINAL` 只在各 shard 本地生效，不跨 shard 去重；若同一订单的不同事件被 `rand()` 分到不同 shard，`orders` 会同时存在 `created` 和 `paid` 两行，`countIf` 可能多算。缓解：用 `uniqExactIf(order_id, status='paid')`、跨 shard `argMax`，或让分片键与 `order_id` 对齐。

**Q5：Producer 的 `--orders` 与 `--rate` 是什么关系？`--orders 0` 表示什么？`

A：`--orders` 是要生成的订单总数，`--rate` 是每秒订单数（按订单限速，不是按事件）；每单 2–4 个事件。`--orders 0` 表示持续运行直到收到 SIGTERM/SIGINT，用于 GKE 持续流量。

**Q6：Producer 的流控与背压有哪两层？`BLOCK` 与抛异常的区别？**

A：两层：① 客户端 `PublishFlowControl`（`message_limit=--max-outstanding` 默认 1000、`byte_limit=10MB`、`BLOCK`）在在途消息/字节达到上限时阻塞 `publish()`；② 主循环维护 `pending` deque，超过 `max_outstanding` 时弹出最旧 future 并 `result(timeout=120)` 等待，限制内存并让发布速率自适应。`BLOCK` 是阻塞等待流控窗口释放，不抛 `FlowControlLimitError`，生产发布更平滑；代价是调用线程可能被阻塞、速率下降。

**Q7：一条坏 JSON 消息最终去哪？为什么不触发 Pub/Sub DLQ 告警？什么情况下才会触发 DLQ？**

A：`ParseFn` 捕获 `ParseError` 后把 `{"error","raw"}` 写入 `gs://<bucket>/deadletter/events/dead-letter-*.jsonl`（60 s 窗口）；该消息在主输出中被丢弃，Dataflow 认为处理完成并 ack，所以 Pub/Sub 不会重试，也不会进 DLQ。只有消息**未被 ack**（例如 `ClickHouseWriter` 持续异常、worker 异常、超 ack deadline）且投递次数达到 `max_delivery_attempts=5` 时，才进入 DLQ topic，进而触发 `events DLQ has messages` 告警（DLQ 订阅未确认 > 0）。

**Q8：`orders_gold.py` 为什么默认对空输入失败？`--allow-empty` 会改变什么？**

A：空输入通常意味着上游断流、silver 当天分区为空、日期参数写错或批处理未运行；如果静默成功，监控会以为当天指标已产出，实际缺失（看板/财务拿到空结果）。默认失败让问题立刻暴露。`--allow-empty` 仅跳过这一门禁：空 source 的 MERGE 不写任何行、不删任何行，读回校验会打印 `merged=0 rows_for_date=<现有行数>`。

**Q9：说明 gold 的 MERGE 为什么幂等，以及如果 `country`/`channel` 为 NULL 会发生什么？**

A：匹配键是 `(metric_date, country, channel)`；重跑同一日期时所有行命中 `WHEN MATCHED THEN UPDATE SET *`，行数不变、指标被覆盖为最新计算值，只有 `updated_at` 变化；新维度走 `WHEN NOT MATCHED THEN INSERT *`。若维度为 NULL，SQL 中 `NULL = NULL` 不为真，导致无法匹配而重复插入或错配；`build_daily_metrics` 用 `coalesce(country, "unknown")` 把 NULL 归一为 `unknown`，保证键可比较、MERGE 幂等。

**Q10：`gold-run` 在刚 `make e2e-produce` 之后执行为什么可能失败？正确顺序是什么？**

A：gold 只读 Iceberg silver；silver 由每日批处理（或手动 `make batch-run`）从 bronze 合并而来；bronze 文件要等 Dataflow 60 s 窗口关闭才落盘。所以生产后立刻 `gold-run` 时 silver 里还没有当天数据，触发空输入质量门禁失败。正确顺序：`e2e-produce` → 等待 ≥ 60–90 s → `make batch-run` → `make gold-run`（或等次日 02:15 的定时批处理）。`make e2e-run` 已内置等待（`BATCH_FLUSH_WAIT`，默认 90s）、`batch-run` 与 `gold-run`，可一键完成；手动分步执行时需自己补上等待与 `batch-run`。

**Q11：`make stream-update` 与 `gcloud dataflow jobs drain` + `make stream-deploy` 分别适用于什么场景？drain 会丢数据吗？**

A：`stream-update` 以同 job_name 原地替换作业图，不中断订阅消费，适用于兼容变更（DoFn 逻辑、运行参数如 `STREAM_MAX_WORKERS`）；drain 用于不兼容结构变更（窗口、算子拓扑）或密钥/地址切换、重提：停止拉取新消息，处理完在途与窗口后以 `DRAINED` 结束，期间未消费消息留在 Pub/Sub 订阅保留 7 天，不丢失；与 `cancel`（立即终止、在途可能丢）不同。

**Q12：密钥轮换时如果先重启 ClickHouse 再 drain Dataflow，而积压很大，会发生什么？正确顺序是？**

A：ClickHouse 新密码生效后旧密码立即失效；旧 Dataflow worker 用旧密码写入会持续失败，批次重试；消息未 ack，会被 Pub/Sub 重投，重试次数达到 5 次后会进入 DLQ，造成一小段“看似丢数据实则在 DLQ”的窗口。更稳妥顺序：先 `gcloud dataflow jobs drain <JOB_ID>`（消息留在 Pub/Sub）→ 新增 Secret 版本 → `make secrets` → 重启 ClickHouse → `make stream-deploy` → `verify_e2e --wait`。只读账号轮换不受此影响（不影响写入，校验脚本读取最新版本）。

**Q13：删除 `clickhouse-server-0` 在 dev（1×1）与 prod（2×2）下的影响分别是什么？恢复靠什么？**

A：dev 单副本：该 Pod 是唯一 server，删除后读写全部中断；StatefulSet 重建同名 Pod 并挂回原 PVC（数据仍在），Keeper 元数据恢复后即可继续服务，不需要重同步；期间 Dataflow 写入失败重试、未 ack 消息留在 Pub/Sub，恢复后消化。prod 2×2：shard 0 的另一副本 `server-1` 继续服务，新 Pod 挂回 PVC 后从同 shard 副本的复制队列拉取缺失 part（`system.replicas` 的 `queue_size` 先升后降 0，`is_readonly=0`）；PDB `minAvailable: 2` 防止滚动/驱逐同时打掉多个副本。

**Q14：如何估算本实例的 ClickHouse 物理存储？`500Gi` PVC 的依据是什么？**

A：日事件 6.06M 行；90 天 TTL → `events_local` 约 545M 行；压缩后单行约 90–130 B → 逻辑约 60–85 GB；`orders_local`/`order_paid_local` 另约 30–50 GB；逻辑合计约 90–130 GB；物理为每 shard 每副本一份 → 2 副本共 2× 逻辑 = 180–260 GB；每 Pod 承载一个 shard 的一份副本 ≈ 一半逻辑 × 合并临时/TTL 安全系数 1.5 ≈ 110–160 GB。`500Gi` 提供约 3 倍余量，足够支撑到 90 天保留 + 重放冗余与未来增长。

**Q15：如果订单量增长 50 倍到 1 亿单/日，最先成为瓶颈的是什么？按什么顺序扩容与改造？**

A：事件量约 303M/日，平均 3,500 events/s、峰值约 53,000 events/s（50×）。瓶颈顺序：① Dataflow worker 数（需从 4 扩到几十甚至上百，或改流式引擎/机型，同时上行带宽与 Pub/Sub 吞吐接近配额）；② ClickHouse 写入（64 桶 × 2 s 固定插入频次无法承载，需要降低插入频次/提高单批大小、增加 shard、降低单条开销，如异步分布式写入 + 调大 flush 间隔）；③ 存储（500Gi PVC 不足，需要 90 天容量重算、可能缩短热保留或做冷热分层）；④ gold/batch 扫描量（silver 日增数十 GB，需要扩大 Dataproc 资源、按分区/事件类型裁剪、考虑把聚合下沉到更细的分区或增量模型）；⑤ 对账与监控复杂度。同时要评估：是否仍用 Dataflow（可能改用更省成本的消费者/Kafka 类方案）、ClickHouse 是否需要多集群/冷热分层、钱花在哪里（Dataflow 与 ClickHouse 都会线性增长，带宽与 Pub/Sub 费用上升）。

### 14.3 术语表

| 术语 | 解释 |
| --- | --- |
| 订单生命周期事件 | `order_created → order_paid → shipment_delivered → (order_refunded)` 或 `order_created → order_cancelled` |
| 事件契约 | 外层 5 字段（`event_id/event_type/ts/source/payload`）的 JSON 结构与字段约束 |
| ordering key | Pub/Sub 发布时指定的有序键，订单实例为 `order_id` |
| `BatchSettings` / `PublishFlowControl` | Pub/Sub 客户端批量与流控配置（`message_limit`/`byte_limit`/`BLOCK`） |
| 优雅退出（graceful shutdown） | 收到 SIGTERM/SIGINT 后停止生成、排空在途 future、关闭客户端的流程 |
| 同 shard 物化视图 | MV 读取本地源表、写入本地目标表，避免 Distributed 扇出重复 |
| `ReplicatedReplacingMergeTree` | ClickHouse 复制去重引擎；`FINAL` 查询时按排序键取版本最大行 |
| `Distributed` 表 | 跨 shard 查询/写入入口；`insert_distributed_sync=1` 同步等待所有 shard |
| 版本列 | `ReplacingMergeTree` 用于决定保留哪一行的列（`updated_at` / `ingested_at`） |
| 状态表 vs 事实表 | `orders` 按 `order_id` 存最新状态；`order_paid` 按 `event_id` 存支付事实 |
| bronze / silver / gold | 原始 Parquet / 去重后的 Iceberg 事件表 / 每日经营指标表 |
| `MERGE INTO` | Iceberg/Spark 的按条件更新或插入，幂等重跑的基础 |
| 质量门禁 | gold 作业对空输入的默认失败（`--allow-empty` 关闭） |
| Workload Identity | GKE Pod 的 KSA 绑定 GSA，无静态密钥访问 GCP |
| PodMonitoring / GMP | GKE 托管 Prometheus 抓取 ClickHouse 9363 `/metrics` 的配置与平台 |
| `verify_e2e.sh` | 只读账号端到端校验脚本（表存在、终态等待、非空、新鲜度、零金额、汇总） |
| SLO / SLI | 服务级别目标 / 指标 |
| at-least-once / 幂等 | 至少一次投递语义 / 同一操作重复执行结果一致 |

### 14.4 命令速查表

```bash
# 端到端（订单实例）
make e2e-schema && make publish-example
make e2e-produce E2E_ORDERS=1000 E2E_RATE=500
make e2e-verify E2E_ARGS="--wait"
sleep 90 && make batch-run && make gold-run
make gold-run GOLD_DATE=2026-12-20
make maintenance-run
make e2e-run

# Producer 直接运行（持续模式 / 可复现）
python examples/orders-realtime/producer/order_event_producer.py \
  --project="$PROJECT_ID" --topic="lakehouse-${ENVIRONMENT}-events-raw" \
  --orders=0 --rate=200 --max-outstanding=1000 --log-level=INFO
# 或使用镜像
docker run --rm -e GOOGLE_APPLICATION_CREDENTIALS=/tmp/adc.json \
  -v "$HOME/.config/gcloud/application_default_credentials.json:/tmp/adc.json:ro" \
  "${REGION}-docker.pkg.dev/${PROJECT_ID}/lakehouse/orders-producer:1.0.0" \
  --project="$PROJECT_ID" --topic="lakehouse-${ENVIRONMENT}-events-raw" --orders=100 --rate=100

# 只读查询
export CH_READER_PW="$(gcloud secrets versions access latest --secret lakehouse-${ENVIRONMENT}-clickhouse-reader-password --project "$PROJECT_ID")"
ch_reader() { kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client --user reader --password "$CH_READER_PW" --format PrettyCompact --query "$1"; }
ch_reader "SELECT status, count() FROM lakehouse.orders FINAL GROUP BY status"

# 运维巡检
kubectl -n lakehouse get pods -o wide
kubectl -n lakehouse get pvc
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs drain <JOB_ID> --region="$REGION"
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=5
gcloud dataproc batches list --region="$REGION" --limit=5
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50
gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 5
gcloud pubsub subscriptions pull "lakehouse-${ENVIRONMENT}-events-dlq-sub" --project "$PROJECT_ID" --limit=10 --auto-ack

# 关键 SQL（写入账号/只读均适用；写操作仅运维）
# 复制健康: SELECT database, table, is_readonly, queue_size, absolute_delay FROM system.replicas;
# 分区 part: SELECT table, partition, count() AS parts, sum(rows) FROM system.parts WHERE active GROUP BY table, partition ORDER BY parts DESC LIMIT 20;
# 新鲜度:   SELECT dateDiff('second', max(ts), now64(3)) FROM lakehouse.events;
# 零金额:   SELECT countIf(amount_cents = 0) FROM lakehouse.orders FINAL WHERE status IN ('paid','delivered','refunded');
```

### 14.5 官方参考链接

**Google Cloud Pub/Sub**

- 文档首页：<https://cloud.google.com/pubsub/docs>
- 订阅属性（ack deadline / 保留 / 重试 / DLQ）：<https://cloud.google.com/pubsub/docs/subscription-properties>
- 死信主题：<https://cloud.google.com/pubsub/docs/dead-letter-topics>
- 消息顺序（ordering keys）：<https://cloud.google.com/pubsub/docs/ordering>
- 流控：<https://cloud.google.com/pubsub/docs/flow-control>
- Schema：<https://cloud.google.com/pubsub/docs/schemas>
- 配额与限制：<https://cloud.google.com/pubsub/quotas>

**Apache Beam**

- 文档首页：<https://beam.apache.org/documentation>
- 编程指南：<https://beam.apache.org/documentation/programming-guide/>
- 执行模型：<https://beam.apache.org/documentation/execution-model/>

**Google Cloud Dataflow**

- 文档首页：<https://cloud.google.com/dataflow/docs>
- 流式管道概念：<https://cloud.google.com/dataflow/docs/concepts/streaming-pipelines>
- 更新现有管道：<https://cloud.google.com/dataflow/docs/guides/updating-a-pipeline>
- 停止管道（drain / cancel）：<https://cloud.google.com/dataflow/docs/guides/stopping-a-pipeline>
- 配额：<https://cloud.google.com/dataflow/quotas>

**ClickHouse**

- 文档首页：<https://clickhouse.com/docs>
- ReplacingMergeTree：<https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree>
- 物化视图：<https://clickhouse.com/docs/materialized-view>
- 分布式表引擎：<https://clickhouse.com/docs/engines/table-engines/special/distributed>
- JSON 函数：<https://clickhouse.com/docs/sql-reference/functions/json-functions>
- Keeper：<https://clickhouse.com/docs/guides/sre/keeper/clickhouse-keeper>

**Apache Iceberg**

- 文档首页：<https://iceberg.apache.org/docs/latest/>
- Spark 读写：<https://iceberg.apache.org/docs/latest/spark-writes/>
- Spark 存储过程（rewrite_data_files / expire_snapshots）：<https://iceberg.apache.org/docs/latest/spark-procedures/>

**Dataproc Serverless**

- 文档首页：<https://cloud.google.com/dataproc-serverless/docs>
- Spark 批处理：<https://cloud.google.com/dataproc-serverless/docs/guides/batch-in-spark>

**Cloud Workflows**

- 文档首页：<https://cloud.google.com/workflows/docs>
- 语法参考：<https://cloud.google.com/workflows/docs/reference/syntax>

**Google Kubernetes Engine**

- 文档首页：<https://cloud.google.com/kubernetes-engine/docs>
- Workload Identity：<https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity>
- 内部负载均衡：<https://cloud.google.com/kubernetes-engine/docs/how-to/internal-load-balancing>
- NetworkPolicy：<https://cloud.google.com/kubernetes-engine/docs/how-to/network-policy>

**Secret Manager**

- 文档首页：<https://cloud.google.com/secret-manager/docs>
- 创建与访问 Secret 版本：<https://cloud.google.com/secret-manager/docs/creating-and-accessing-secrets>

**Artifact Registry 与 Artifact Analysis**

- 文档首页：<https://cloud.google.com/artifact-registry/docs>
- 推送与拉取 Docker 镜像：<https://cloud.google.com/artifact-registry/docs/docker/pushing-and-pulling>
- 容器漏洞扫描（Artifact Analysis）：<https://cloud.google.com/artifact-analysis/docs>

**其他**

- Cloud Monitoring 告警：<https://cloud.google.com/monitoring/alerts>
- Cloud Scheduler：<https://cloud.google.com/scheduler/docs>
- BigLake：<https://cloud.google.com/biglake/docs>
- Cloud NAT：<https://cloud.google.com/nat/docs>
- Apache Spark SQL MERGE：<https://spark.apache.org/docs/latest/sql-ref-syntax-dml-merge-table.html>

**仓库内部文档**

- [README.md](../../../README.md)
- [examples/orders-realtime/README.md](../../../examples/orders-realtime/README.md)
- [docs/operations.md](../../../docs/operations.md)（巡检、监控告警、备份恢复、发布回滚、密钥轮换、扩容、故障 Playbook、成本）
- [docs/security.md](../../../docs/security.md)（CVE 治理、容器与网络加固、IAM 矩阵、安全检查清单）
- [examples/orders-realtime/producer/order_event_producer.py](../../../examples/orders-realtime/producer/order_event_producer.py)、[producer/Dockerfile](../../../examples/orders-realtime/producer/Dockerfile)、[k8s/producer-deployment.yaml](../../../examples/orders-realtime/k8s/producer-deployment.yaml)
- [examples/orders-realtime/sql/001_orders_schema.sql](../../../examples/orders-realtime/sql/001_orders_schema.sql)、[002_dashboard_queries.sql](../../../examples/orders-realtime/sql/002_dashboard_queries.sql)
- [examples/orders-realtime/pipelines/orders_gold.py](../../../examples/orders-realtime/pipelines/orders_gold.py)、[verify_e2e.sh](../../../examples/orders-realtime/verify_e2e.sh)
- [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py)、[pipelines/streaming/transforms.py](../../../pipelines/streaming/transforms.py)
- [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py)、[pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py)
- [sql/clickhouse/001_init.sql](../../../sql/clickhouse/001_init.sql)、[charts/clickhouse/values.yaml](../../../charts/clickhouse/values.yaml)、[values-prod.yaml](../../../charts/clickhouse/values-prod.yaml)
- [infra/orchestration.tf](../../../infra/orchestration.tf)、[infra/pubsub.tf](../../../infra/pubsub.tf)、[infra/monitoring.tf](../../../infra/monitoring.tf)、[infra/iam.tf](../../../infra/iam.tf)、[infra/gke.tf](../../../infra/gke.tf)、[infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)
- [tests/test_transforms.py](../../../tests/test_transforms.py)、[tests/test_order_producer.py](../../../tests/test_order_producer.py)

---

> 课程维护提示：本课程中的命令、表结构、参数均已对照仓库文件（`Makefile`、`examples/orders-realtime/`、`pipelines/`、`infra/`、`charts/clickhouse/`）核对；若后续代码变更（例如修改 `STREAM_ARGS`、`001_orders_schema.sql`、`orders_gold.py` 参数），请同步更新本章节与 [en.md](en.md)。示例输出中的数字与 ID 均为示意。




