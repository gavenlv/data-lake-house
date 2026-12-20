# Lakehouse 从 0 到专家培训体系

面向本仓库（GCS + Iceberg + Pub/Sub + Dataflow + ClickHouse on GKE + Dataproc Serverless + BigQuery/BigLake 元数据 + Terraform/Helm）的全套生产级培训资料。每个技术一门完整课程：从零基础到专家、Lab 驱动、Mermaid 图解、官方文档链接，最后用一套**生产级跨境电商订单实时分析**端到端实例把所有技术串起来。

每门课程提供严格分离的中文版（`zh.md`）与英文版（`en.md`），内容结构与深度一致。

> 配套系统设计文档（为什么这样选型、架构权衡、容量与成本模型、ADR）：[docs/design/README.md](../design/README.md)

## 课程地图

```mermaid
flowchart TD
    A["00 学习路径<br/>本页"] --> B["01 Apache Iceberg<br/>表格式 / 湖存储 / REST Catalog"]
    A --> C["02 ClickHouse<br/>实时服务层 / MergeTree / Keeper"]
    A --> D["03 流式管道<br/>Pub/Sub + Apache Beam + Dataflow"]
    A --> E["04 批处理<br/>Dataproc Serverless + PySpark + Iceberg"]
    A --> F["05 平台工程<br/>Terraform + GKE + Helm + IAM + 可观测"]
    B --> G["06 端到端生产实例<br/>跨境电商订单实时分析平台"]
    C --> G
    D --> G
    E --> G
    F --> G
```

## 课程清单

| 编号 | 技术 / 主题 | 中文 | English | 前置课程 | 配套仓库代码 |
| --- | --- | --- | --- | --- | --- |
| 01 | Apache Iceberg（含 BigLake REST Catalog） | [zh.md](01-iceberg/zh.md) | [en.md](01-iceberg/en.md) | 无 | `pipelines/batch/`、`infra/orchestration.tf` |
| 02 | ClickHouse on GKE（Keeper / 复制 / 分布式 / 运维） | [zh.md](02-clickhouse/zh.md) | [en.md](02-clickhouse/en.md) | 无 | `charts/clickhouse/`、`sql/clickhouse/` |
| 03 | 流式管道（Cloud Pub/Sub + Apache Beam + Dataflow） | [zh.md](03-streaming-pubsub-dataflow/zh.md) | [en.md](03-streaming-pubsub-dataflow/en.md) | 无 | `pipelines/streaming/`、`infra/pubsub.tf` |
| 04 | 批处理（Dataproc Serverless + PySpark + Iceberg + Workflows） | [zh.md](04-batch-spark-dataproc/zh.md) | [en.md](04-batch-spark-dataproc/en.md) | 01 | `pipelines/batch/`、`infra/workflows/` |
| 05 | 平台工程（GCP 网络 / GKE / Helm / IAM / Terraform / 可观测 / 安全） | [zh.md](05-platform-gcp-gke-terraform/zh.md) | [en.md](05-platform-gcp-gke-terraform/en.md) | 无 | `infra/`、`charts/clickhouse/`、`.github/` |
| 06 | 端到端生产实例：跨境电商订单实时分析平台 | [zh.md](06-e2e-orders-production/zh.md) | [en.md](06-e2e-orders-production/en.md) | 01–05 | `examples/orders-realtime/` |

## 推荐学习顺序

```mermaid
flowchart LR
    S1["阶段 1 基础<br/>01 Iceberg + 02 ClickHouse 前 4 章"] --> S2["阶段 2 数据链路<br/>03 Streaming + 04 Batch"]
    S2 --> S3["阶段 3 平台化<br/>05 Platform"]
    S3 --> S4["阶段 4 综合实战<br/>06 端到端生产实例<br/>+ 故障演练 / 容量规划 / 安全清单"]
```

- **数据工程师路线**：01 → 04 → 03 → 06（重点学建模、MERGE、窗口与幂等）
- **实时分析 / DBA 路线**：02 → 03 → 06（重点学 MergeTree、物化视图、FINAL、查询调优）
- **平台 / SRE 路线**：05 → 02（部署架构）→ 06（重点学 GKE/Terraform/Workload Identity/可观测/成本）
- **全栈负责人路线**：按 01 → 02 → 03 → 04 → 05 → 06 顺序完成，配合 [docs/operations.md](../operations.md) 与 [docs/security.md](../security.md)

## 课程统一约定

- **难度分级**：每章标注 L1 零基础 → L2 进阶 → L3 生产实战 → L4 专家。
- **Lab 驱动**：每章包含可在本仓库直接执行的实验（`make` 目标、`gcloud`/`kubectl`/SQL/PySpark 提交命令）与预期观察。
- **图文并茂**：核心概念均配 Mermaid 图（架构图、时序图、状态机、存储结构图、流程图等），可在 GitHub / VS Code / 支持 Mermaid 的渲染器中直接查看。
- **官方依据**：关键参数与结论均附官方文档链接（Iceberg、ClickHouse、Apache Beam、Dataflow、Pub/Sub、Spark、Dataproc Serverless、GCP、Kubernetes、Terraform、Helm）。
- **严格分语言**：中文版全中文（保留技术专有名词与代码），英文版全英文。
- **与本仓库一致**：课程中的文件路径、命令、参数、表结构均对应本仓库真实代码；通用扩展内容会明确标注“通用能力 / 扩展”。

## 端到端生产实例（不是 Demo）

[examples/orders-realtime/](../../examples/orders-realtime/README.md) 提供一套完整可运行的生产级实战：

- 生产级事件发布器（批量、流控、ordering key、优雅退出、可复现的订单生命周期）
- ClickHouse 订单最新状态表 + 支付事实表 + 物化视图（ReplacingMergeTree 幂等语义）
- Iceberg silver → gold 每日经营指标（PySpark + MERGE + 数据质量门禁）
- 只读账号端到端校验脚本与数据质量不变量检查
- 持续流量的 GKE Deployment（Workload Identity、加固容器）
- 完整运行手册、容量/成本估算、故障演练与扩展路线见 [06 端到端课程](06-e2e-orders-production/zh.md)（[English](06-e2e-orders-production/en.md)）

快速体验：

```bash
make e2e-run          # 事件生产 -> ClickHouse 秒级校验 -> Gold 批处理（默认 1000 单）
E2E_ORDERS=5000 make e2e-run
```
