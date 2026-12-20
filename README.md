# Data Lakehouse on GCP

低成本、实时可查的混合架构 Lakehouse 可部署脚手架：**GCS + Iceberg（湖存储）**、**Pub/Sub + Dataflow（流处理）**、**ClickHouse on GKE（秒级实时服务层）**、**Dataproc Serverless PySpark（批处理）**、**BigLake Metastore Iceberg REST Catalog（托管元数据）**。

配套文档：

- [docs/design/README.md](docs/design/README.md)：系统设计与架构决策（总体架构与 C4 视图、逐技术选型理由与替代方案、数据架构、可靠性/容量/成本模型、安全架构、ADR 决策记录）
- [docs/training/README.md](docs/training/README.md)：从 0 到专家培训体系（Iceberg、ClickHouse、流式、批处理、平台工程、端到端生产实例，中英双语、Lab 驱动、Mermaid 图解）
- [docs/operations.md](docs/operations.md)：生产运维手册（巡检、监控告警、备份恢复、发布回滚、密钥轮换、扩容、故障 Playbook、成本）
- [docs/security.md](docs/security.md)：CVE/供应链治理流程、容器与网络加固、IAM 矩阵、上线安全检查清单

## 需求与设计对应

| 需求 | 设计 |
| --- | --- |
| 低成本 | 单可用区 GKE、通用节点池 Spot、GCS 生命周期自动降冷（Nearline → Coldline）、批处理 Serverless 按需计费、ClickHouse 单副本起步可横向扩、无 Kafka/Hadoop 常驻集群、无第三方 Helm Chart |
| 不引入有 CVE 的开源包 | 控制面全部用 GCP 托管服务；自托管面只有 ClickHouse 一个组件，官方镜像 + digest 锁定 + Artifact Analysis 扫描；Python 依赖精确锁定 + CI `pip-audit` 门禁 |
| 支持 GCP 部署 | 全部基础设施由 Terraform 描述（VPC/NAT/GKE/GCS/Pub/Sub/IAM/Secret Manager/Artifact Registry/Workflows/Scheduler/Monitoring），集群内仅一个自研 Helm Chart |
| 大规模数据 | bronze 区 Parquet + Zstd 直接沉淀在 GCS，Iceberg 表按天分区，存储与计算分离，可扩到 PB 级；bronze 自动转冷存储；每周维护任务合并小文件、过期快照 |
| 实时访问 | Pub/Sub → Dataflow → ClickHouse（4s 窗口 + 2s 缓冲聚合成批 + `insert_distributed_sync`），写入即可查；`ReplacingMergeTree` 保证 at-least-once 下的幂等 |

## 架构

```mermaid
flowchart LR
    P[业务事件] -->|publish| PS[Pub/Sub<br/>events-raw]
    PS -->|订阅| DF[Dataflow<br/>解析 / 分流]
    DF -->|60s 窗口 Parquet| GCS[(GCS 数据桶<br/>bronze / lakehouse)]
    DF -->|4s 窗口批量插入| CH[(ClickHouse on GKE<br/>Keeper + ReplicatedMergeTree)]
    DF -->|解析失败| DLQ[GCS deadletter]
    PS -.->|5 次失败| PSDLQ[Pub/Sub DLQ topic]
    SCH[Cloud Scheduler<br/>每日入湖 / 每周维护] --> WF[Cloud Workflows] --> DP[Dataproc Serverless<br/>PySpark]
    GCS -->|lookback 窗口读取| DP
    DP -->|MERGE INTO / 维护| ICE[(Iceberg 表<br/>BigLake REST Catalog)]
    ICE --- GCS
    CH --> BI[BI / 应用查询<br/>reader 只读账号]
    ICE --> CH
```

- **热路径（秒级）**：事件经 Pub/Sub 进入 Dataflow，同时写 bronze Parquet（持久化、可重算）与 ClickHouse（实时查询）。
- **批路径（每日，幂等可重跑）**：Dataproc Serverless 读取最近 `lookback-hours` 内修改过的 bronze 文件，批内按 `event_id` 去重后 `MERGE INTO` Iceberg silver 表（仅当 `source.ts >= target.ts` 才更新）。
- **维护路径（每周）**：`rewrite_data_files` 合并流式小文件，`expire_snapshots` 清理过期快照（保留最近 N 个/天数）。
- **元数据**：BigLake Metastore 的 Iceberg REST Catalog，无自建 HMS/Postgres。
- **网络**：GKE 私有节点 + Cloud NAT + 私有控制面；ClickHouse 通过 GKE Internal LoadBalancer 暴露给同 VPC 的 Dataflow worker，NetworkPolicy 仅放行 `10.0.0.0/8` 与集群内组件。
- **可观测**：Cloud Monitoring 告警（DLQ、订阅积压），ClickHouse 9363 `/metrics` 由 GKE Managed Prometheus（PodMonitoring）抓取。

## 目录结构

```
infra/                       Terraform：VPC/NAT、GKE（Dataplane V2/WI/私有节点/维护窗口/托管 Prometheus）、
                             GCS、Artifact Registry、Pub/Sub + DLQ 订阅、Secret Manager（读/写双账号）、
                             最小权限 SA、Workflows + 双 Scheduler、Cloud Monitoring 告警
  workflows/submit_batch.yaml  通用 Spark 批处理工作流（提交 Dataproc batch 并轮询）
  backend.tf.example           GCS 远端 state 配置示例
charts/clickhouse/           自研 Helm Chart：Keeper + ClickHouse 集群（加固安全上下文 / NetworkPolicy /
                             PDB / PodMonitoring / 读写账号分离 / 拓扑分布）
  values.yaml                  开发默认值
  values-prod.yaml             生产 overlay（2 shard × 2 replica、Keeper 3 副本、PDB、PodMonitoring）
sql/clickhouse/001_init.sql  ClickHouse 本地表 + Distributed 表 DDL
pipelines/streaming/         Dataflow（Apache Beam）：Pub/Sub → GCS Parquet + ClickHouse（含字段边界校验）
pipelines/batch/             Dataproc Serverless（PySpark）：bronze → Iceberg MERGE、Iceberg 维护任务
scripts/                     bootstrap.sh（catalog/双密码/发布代码）、pin-images.py、check-images.py
examples/orders-realtime/    生产级端到端实例：跨境电商订单实时分析（Producer / ClickHouse 订单建模与 MV /
                             Iceberg gold 作业 / 只读账号校验脚本 / GKE Producer Deployment）
tests/                       Python 单测（转换逻辑边界、脚本门禁、订单事件生命周期），共 30 个用例
docs/design/                 系统设计与架构决策文档（总体架构、技术选型理由、数据架构、可靠性与成本、安全架构）
  adr/                       Architecture Decision Records（13 条关键决策：背景/决策/代价/重评触发条件）
docs/training/               从 0 到专家培训体系（6 门课程中英双语 + 端到端生产实例）
docs/operations.md           生产运维手册；docs/security.md 安全与供应链治理文档
.github/workflows/ci.yml     单测 + pip-audit CVE 门禁 + terraform fmt/validate + helm lint/template + 镜像检查
```

## 快速开始（开发环境）

前置：已安装并登录 `gcloud`（`gcloud auth login && gcloud auth application-default login`）、Terraform >= 1.6、Helm、kubectl、Python 3.12；在 GCP 项目上有 Owner 或等价权限。

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET=$PROJECT_ID-lakehouse-$ENVIRONMENT

# 0) 基础设施
make tf-apply

# 1) 创建 BigLake Iceberg catalog、生成 ClickHouse 读写账号密码版本、发布批处理代码
make bootstrap

# 2) （必须）把官方镜像 digest 写回 values.yaml，并通过 Artifact Analysis 扫描后再上线
make pin-images

# 3) 部署 ClickHouse（自动同步密码 Secret）
make helm-install

# 4) 初始化 ClickHouse 库表
make ddl

# 5) 提交 Dataflow 流式作业（本地需能 import apache-beam）
python -m pip install -r pipelines/streaming/requirements.txt
make stream-deploy

# 6) 冒烟：发一条事件，数秒后在 ClickHouse 查询
make smoke
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client --user lakehouse \
  --password "$(gcloud secrets versions access latest --secret lakehouse-dev-clickhouse-password --project $PROJECT_ID)" \
  --query "SELECT event_id, event_type, ts, source FROM lakehouse.events FINAL ORDER BY ts DESC LIMIT 5"

# 7) 手动触发一次入湖批处理与 Iceberg 维护（定时任务已由 Terraform 创建）
make batch-run
make maintenance-run
```

## 生产部署差异

生产环境在上面的流程上做以下覆盖（完整检查项见 [docs/security.md](docs/security.md#7-安全检查清单上线前逐项确认)）：

```bash
# 1) infra/terraform.tfvars：deletion_protection=true、收紧 master_authorized_cidrs、
#    alert_notification_channel_ids、容量参数；按 infra/backend.tf.example 启用 GCS 远端 state
make tf-plan && make tf-apply

# 2) 使用生产 overlay 部署 ClickHouse（2 shard × 2 replica + Keeper 3 副本 + PDB + PodMonitoring）
make helm-install VALUES_FILE=charts/clickhouse/values-prod.yaml

# 3) 流式作业可按吞吐调整 worker 数/机型
make stream-deploy STREAM_MAX_WORKERS=8 STREAM_WORKER_MACHINE_TYPE=n2-standard-4

# 4) 后续兼容变更原地更新
make stream-update
```

生产 overlay 与默认值的差异：`server.shards=2`、`server.replicas=2`、`keeper.replicas=3`、更大 PVC/资源、`podDisruptionBudget` 开启（`minAvailable: 2`）、`PodMonitoring` 开启、`loadBalancerSourceRanges` 限 `10.0.0.0/8`。ClickHouse 节点池至少需要 2 个节点（`clickhouse_min_nodes=2`）。

## 数据契约

Pub/Sub 消息体为 JSON（UTF-8）：

```json
{"event_id": "e-1", "event_type": "page_view", "ts": 1734652800123, "source": "web", "payload": {"url": "/home"}}
```

- `event_id`、`event_type`、`ts` 必填；`ts` 支持 epoch 秒、epoch 毫秒、ISO-8601（无时区按 UTC）。
- 长度限制：`event_id ≤ 256`、`event_type ≤ 128`、`source ≤ 64` 字符，`payload ≤ 1MB`；超限或解析失败的消息写入 `gs://<bucket>/deadletter/events/`，不会阻塞主链路。
- `payload` 任意 JSON，统一存为紧凑字符串（ClickHouse `String` / Iceberg `STRING`）。
- ClickHouse 表：`lakehouse.events_local`（`ReplicatedReplacingMergeTree`，按 `event_type, ts, event_id` 去重，90 天 TTL）与 `lakehouse.events`（`Distributed` 写入/查询入口）。查询去重使用 `FINAL`。
- 账号：`lakehouse`（写入 + 运维，密码 `lakehouse-<env>-clickhouse-password`）；`reader`（只读 profile，密码 `lakehouse-<env>-clickhouse-reader-password`，供 BI/临时查询）。
- Iceberg 表：`lakehouse.silver.events`，按 `days(ts)` 分区，format-version 2，Zstd Parquet。

## CVE 与供应链治理（摘要）

详见 [docs/security.md](docs/security.md)。

1. 托管优先，自托管面仅 ClickHouse；无第三方 Helm Chart。
2. 镜像 tag + digest 双锁定（`make pin-images`），`check-images.py` 禁止 `:latest`；写回 digest 后可用 `REQUIRE_DIGEST=1` 开启严格门禁；Artifact Registry + Artifact Analysis 扫描；可接入 Binary Authorization（`enable_binary_authorization=true`）。
3. 容器加固：非 root、只读根文件系统、drop ALL caps、seccomp RuntimeDefault、默认用户仅本机、Keeper 禁用 SA token 挂载、敏感信息仅经 Secret 注入。
4. 依赖治理：streaming 依赖精确锁版本 + CI `pip-audit`；Iceberg jar 版本集中在 Terraform 变量；纯 Python 标准库转换逻辑便于审计与单测。
5. IAM：6 个独立最小权限服务账号；ClickHouse 通过 Workload Identity 绑定 GSA，无静态密钥。

## 运维与排障

详见 [docs/operations.md](docs/operations.md)，覆盖：日常巡检 SQL、监控告警与指标、GCS/Iceberg/ClickHouse 备份恢复、Terraform/Helm/Dataflow/批处理发布与回滚、Secret 轮换步骤、ClickHouse/Dataflow 扩容策略、DLQ/节点故障/作业失败/积压 Playbook、成本管理。

## 系统设计与架构决策

为什么是这套架构、为什么选这些技术而不是替代方案，详见 [docs/design/README.md](docs/design/README.md)：

| 文档 | 核心内容 |
| --- | --- |
| [设计总览与索引](docs/design/README.md) | 一句话架构、设计原则、关键约束、ADR 摘要索引、评审流程 |
| [01 系统总体设计](docs/design/01-system-overview.md) | 业务目标、功能/非功能需求与 SLO、非目标、C4 Context/Container/Component、数据流时序、部署拓扑 |
| [02 技术选型与解析](docs/design/02-technology-selection.md) | Iceberg / BigLake / GCS / Pub/Sub / Dataflow / Dataproc Serverless / ClickHouse / Workflows / GKE+Helm / Terraform / Workload Identity / 可观测的候选方案对比、选择理由、代价与重评触发条件；整体备选架构对比 |
| [03 数据架构设计](docs/design/03-data-architecture.md) | 分层模型、事件契约与 Schema 演进、at-least-once 幂等收敛、乱序/迟到、批流口径对账、ClickHouse/Iceberg 建模、质量门禁与建模边界 |
| [04 可靠性、可扩展性与成本](docs/design/04-reliability-scalability-cost.md) | SLO/错误预算、FMEA、备份恢复与 RTO/RPO、容量估算公式与算例、扩展杠杆、成本结构与降本清单、演进路线 |
| [05 安全架构设计](docs/design/05-security-architecture.md) | 信任边界与 STRIDE 威胁模型、6 服务账号与权限矩阵、Workload Identity 流程、网络与运行时安全、数据保护/审计、残余风险与安全基线 |
| [ADR 决策记录](docs/design/adr/README.md) | 13 条关键架构决策（001–013）：背景、决策、候选权衡、结果、重评触发条件 |

## 培训体系与端到端生产实例

- 培训入口：[docs/training/README.md](docs/training/README.md)
  - `01-iceberg`：Apache Iceberg 从 0 到专家（含 BigLake REST Catalog 部署架构）
  - `02-clickhouse`：ClickHouse 从 0 到专家（MergeTree/Keeper/复制/物化视图/调优/运维，单一进阶课程）
  - `03-streaming-pubsub-dataflow`：Pub/Sub + Apache Beam + Dataflow 流式管道
  - `04-batch-spark-dataproc`：Dataproc Serverless + PySpark + Iceberg MERGE + Workflows
  - `05-platform-gcp-gke-terraform`：GCP 网络/GKE/Helm/IAM/Workload Identity/Terraform/可观测/成本
  - `06-e2e-orders-production`：跨境电商订单实时分析平台端到端生产实例（含故障演练、容量与成本估算）
- 端到端实例代码：[examples/orders-realtime/](examples/orders-realtime/README.md)

```bash
make e2e-run      # 创建订单表 -> 生产订单生命周期事件 -> 秒级入库校验 -> Iceberg gold 批处理
make gold-run     # 仅运行 gold 每日经营指标（可指定 GOLD_DATE=YYYY-MM-DD 回刷）
make e2e-verify   # 使用只读账号执行端到端与数据质量校验
```

## 本地校验

```bash
make test     # 30 个 Python 单测（转换逻辑、脚本门禁、订单生命周期）
make lint     # terraform fmt -check、helm lint/template（默认 + prod）、镜像 tag/digest 检查
make cve      # pip-audit 扫描 streaming 依赖
```

已在本地通过：`terraform validate`（google provider 6.50.0）、`helm lint` / `helm template`（默认与 prod overlay）、30 个单元测试、`scripts/check-images.py` 两种模式。

## 已知限制与后续演进

- 本仓库未在真实 GCP 项目执行 `terraform apply` / `helm install`；首次部署需按实际项目验证 BigLake catalog 创建命令（`gcloud components update` 保持 Cloud SDK 较新）与 Iceberg 存储过程在 BigLake REST Catalog 上的支持情况。
- ClickHouse 当前为 VPC 内明文访问（Internal LB + NetworkPolicy），跨 VPC/混合云接入前需补 TLS 或 Private Service Connect。
- `infra/variables.tf` 中 `dataproc_runtime_version` 与 `iceberg_spark_runtime` 需成对匹配；升级 runtime 时同步修改 `Makefile` 中 `WORKFLOW_PROPERTIES` 的 jar 坐标。
