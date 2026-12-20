# Architecture Decision Records（ADR）

本目录记录 Lakehouse 平台的关键架构决策。每条 ADR 固定结构：**状态、背景、决策、候选方案、结果（收益/代价）、重评触发条件、相关文件**。更完整的选型分析见 [../02-technology-selection.md](../02-technology-selection.md)。

## 状态约定

| 状态 | 含义 |
| --- | --- |
| Proposed | 提议中，尚未生效 |
| Accepted | 已采纳并落地到代码/配置 |
| Superseded | 被后续 ADR 取代（需注明替代者） |
| Deprecated | 不再使用（保留记录供追溯） |

## ADR 索引

| ID | 标题 | 状态 | 主题 |
| --- | --- | --- | --- |
| [001](001-iceberg-table-format.md) | 采用 Apache Iceberg 作为开放表格式 | Accepted | 湖存储表格式 |
| [002](002-managed-biglake-rest-catalog.md) | 使用 BigLake 托管 Iceberg REST Catalog | Accepted | 元数据目录 |
| [003](003-gcs-object-storage-lifecycle.md) | GCS + Parquet/Zstd + 生命周期分层 | Accepted | 对象存储与成本分层 |
| [004](004-pubsub-dataflow-hybrid-ingest.md) | Pub/Sub + Dataflow 双写 bronze 与 ClickHouse | Accepted | 流式接入与处理 |
| [005](005-dataproc-serverless-batch.md) | Dataproc Serverless 承担批处理与维护 | Accepted | 批处理计算 |
| [006](006-clickhouse-gke-helm.md) | ClickHouse 自研 Helm 部署在 GKE | Accepted | 实时服务部署形态 |
| [007](007-clickhouse-modeling.md) | ClickHouse ReplacingMergeTree + Distributed + 本地表 MV | Accepted | 服务层数据建模 |
| [008](008-workflows-scheduler-orchestration.md) | Cloud Workflows + Scheduler 编排批处理 | Accepted | 工作流编排 |
| [009](009-terraform-and-custom-helm.md) | Terraform + 自研轻量 Helm Chart | Accepted | IaC 与部署模板 |
| [010](010-workload-identity-least-privilege.md) | Workload Identity + 分组件最小权限服务账号 | Accepted | 身份与权限 |
| [011](011-supply-chain-security.md) | 供应链安全内建（官方镜像/digest/扫描/CI 门禁） | Accepted | 供应链安全 |
| [012](012-event-envelope-contract.md) | 统一事件信封契约 + payload 字符串承载 | Accepted | 数据契约 |
| [013](013-managed-observability.md) | Cloud Monitoring + GMP/PodMonitoring 可观测 | Accepted | 可观测性 |

## 新增 ADR 模板

```markdown
# ADR-XXX：<决策标题>

- 状态：Proposed / Accepted / Superseded by ADR-YYY / Deprecated
- 日期：YYYY-MM
- 关联：<相关设计文档、代码文件、Issue/PR>

## 背景
<业务/技术约束，为什么现在要做这个决定；关键非功能需求>

## 决策
<一句话结论 + 关键实现参数/边界>

## 候选方案与权衡
| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |

## 结果
### 正面
### 代价与风险 / 缓解

## 重评触发条件
<什么指标/业务变化出现时重新评估>

## 相关文件
- ...
```

## 维护规则

1. 改变已 Accepted 的关键决策时，新增一条 ADR 并将其状态设为 `Superseded`，注明替代 ADR，不删除历史记录。
2. ADR 必须与代码同步：落地变更的 PR 同时新增/更新 ADR 与相关设计文档。
3. 评审时先读 ADR 的“背景/代价/重评触发条件”，再评审实现细节。
