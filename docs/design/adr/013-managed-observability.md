# ADR-013：Cloud Monitoring + GMP/PodMonitoring 可观测

- 状态：Accepted
- 日期：2026-12
- 关联：[02-technology-selection.md](../02-technology-selection.md) §3.12、[infra/monitoring.tf](../../../infra/monitoring.tf)

## 背景

平台需要及时发现：消息进入 DLQ、流式订阅积压、ClickHouse 复制延迟/写入失败/parts 压力、批处理失败与数据新鲜度下降。团队规模小，维护自建 Prometheus + Alertmanager + Grafana 高可用栈（含存储、升级、备份与补丁）成本高；同时 GCP 托管服务指标天然在 Cloud Monitoring 中。

## 决策

- 使用 **Cloud Monitoring** 作为指标/告警控制面：
  - Terraform 声明两条告警策略：
    - `dlq_backlog`：DLQ 订阅 `subscription/num_undelivered_messages > 0`（60s alignment MAX）；
    - `stream_backlog`：主订阅未确认消息 > `stream_backlog_alert_threshold`（默认 10000）持续 300s；
  - 通知渠道通过 `alert_notification_channel_ids` 注入（为空时仅创建策略不发通知，生产必须绑定）。
- 使用 **GKE Managed Service for Prometheus（GMP）**：
  - GKE 集群 `monitoring_config.managed_prometheus.enabled = true`；
  - 生产 overlay 开启 `PodMonitoring`，以 30s 间隔抓取 ClickHouse Pod 9363 `/metrics`；
  - 通过 `system.replicas`、`system.parts`、`system.query_log` 查询做深度巡检（operations 文档）。
- 日志与审计：Cloud Logging 收集 GKE/Dataflow/Dataproc/Workflow 日志；Workflow 执行记录与 Cloud Audit Logs 提供操作追溯。

## 候选方案与权衡

| 方案 | 运维 | GCP 集成 | 成本 | 结论 |
| --- | --- | --- | --- | --- |
| Cloud Monitoring + GMP | 托管、无状态 | Pub/Sub/Dataflow/GKE 指标原生；PromQL 查询 | 按指标量计费 | **采用** |
| 自建 Prometheus + Grafana + Alertmanager | 需高可用/存储/升级/备份 | 需额外部署与暴露、IAM 集成 | 资源+人力成本高 | 不选（当前规模） |
| 第三方 SaaS APM/观测 | 功能丰富 | 需 agent/采买/网络配置 | 合同成本高 | 备选（组织统一时） |
| 仅依赖日志/人工巡检 | 最简单 | — | 故障发现滞后 | 不选 |

## 结果

### 正面

- 零自建监控集群；核心告警（DLQ/积压）由一个 Terraform 文件声明并可版本化。
- ClickHouse 通过 PodMonitoring 抓取原生指标，保留 PromQL 熟悉度；与 Cloud Logging/审计同一控制面与 IAM。
- 与 GKE 生命周期一致（维护窗口、自动升级不破坏监控采集）。

### 代价与风险 / 缓解

- 默认 `alert_notification_channel_ids` 为空：文档明确要求生产配置，否则告警无人收到；建议 CI/评审检查非空。
- 观测覆盖仍有扩展项：ClickHouse 复制延迟、写入失败率、Gold/新作业失败、数据新鲜度 SLA 等尚未全部声明为告警策略，按 operations 文档扩展。
- 高基数/高日志量成本：控制自定义指标、日志保留与采样。
- 看板与多源关联能力弱于 Grafana/Loki 组合：可用 Cloud Monitoring 查询 + SQL 巡检补充；如组织需要统一观测再评估。

## 重评触发条件

- 需要跨 GCP/其他云统一观测或高度定制看板 → 评估 Grafana/Prometheus 托管方案；
- 告警/指标规模增长导致 Cloud Monitoring 成本显著上升 → 治理基数/采样或比较自建成本；
- 合规要求日志集中留存更长时间或跨区域归档 → 配置 Logging sink 到 GCS/BigQuery 等。

## 相关文件

- [infra/monitoring.tf](../../../infra/monitoring.tf)
- [infra/gke.tf](../../../infra/gke.tf)（`monitoring_config`）
- [charts/clickhouse/values-prod.yaml](../../../charts/clickhouse/values-prod.yaml)（PodMonitoring）
- [charts/clickhouse/templates/podmonitoring.yaml](../../../charts/clickhouse/templates/podmonitoring.yaml)
- [docs/operations.md](../../operations.md) §2
