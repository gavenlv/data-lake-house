# 课程 05：GCP 平台工程层实战——网络、GKE、Kubernetes、IAM、存储、供应链与 FinOps

> 所属仓库：`data-lake-house` · 难度：零基础 → 专家 · 形式：章节讲解 + Mermaid 图示 + 仓库代码走读 + 可运行实验
> 先修课程：Linux / 容器 / Kubernetes 基础、GCP 基本概念（项目、区域、可用区）· 建议课时：16–24 小时（含实验）
> 配套文档：[生产运维手册](../../operations.md) · [安全与 CVE 治理](../../security.md) · [仓库 README](../../../README.md)

本课程只聚焦一件事：**把 `data-lake-house` 仓库里的 GCP 平台工程层讲透**—— Terraform 基础设施、VPC 与 GKE 网络、Kubernetes 工作负载与加固 Helm Chart、IAM / Workload Identity / Secret Manager、GCS 存储、Artifact Registry 与供应链、Cloud Monitoring / Logging 可观测性、成本治理，以及 Workflows + Scheduler 编排底座。数据管道本身的业务逻辑（Beam / PySpark / Iceberg）属于其他课程，本课程只在解释平台如何承载它们时引用。

---

## 如何使用本课程

| 章节 | 主题 | 对应仓库文件 | 建议产出 |
| --- | --- | --- | --- |
| 第 1 章 | 平台总览与生产架构 | `README.md`、`infra/*.tf` | 能画出端到端架构并解释每条链路 |
| 第 2 章 | Terraform 工程化 | [versions.tf](../../../infra/versions.tf)、[main.tf](../../../infra/main.tf)、[outputs.tf](../../../infra/outputs.tf) | 能审阅并安全执行 plan/apply |
| 第 3 章 | GCP 网络与 GKE 生产架构 | [network.tf](../../../infra/network.tf)、[gke.tf](../../../infra/gke.tf) | 能解释地址规划、NAT、私有控制面与节点池 |
| 第 4 章 | Kubernetes 工作负载与 Helm | `charts/clickhouse/**` | 能逐行读懂加固 Chart 并回滚 |
| 第 5 章 | IAM、Workload Identity、Secret Manager | [iam.tf](../../../infra/iam.tf)、[storage.tf](../../../infra/storage.tf)、[bootstrap.sh](../../../scripts/bootstrap.sh) | 能复核 6 个 SA 的最小权限与密码轮换 |
| 第 6 章 | GCS Lakehouse 存储 | [storage.tf](../../../infra/storage.tf) | 能设计前缀布局、生命周期与恢复 |
| 第 7 章 | 可观测性与 SRE | [monitoring.tf](../../../infra/monitoring.tf) | 能写日志查询、设计 SLI/SLO |
| 第 8 章 | Artifact Registry 与供应链安全 | [pin-images.py](../../../scripts/pin-images.py)、[check-images.py](../../../scripts/check-images.py)、[ci.yml](../../../.github/workflows/ci.yml) | 能跑通镜像门禁与 CI 全链路 |
| 第 9 章 | 成本与 FinOps | `Makefile`、`docs/operations.md` §8 | 能估算成本并做降本决策 |
| 第 10 章 | Workflows 与 Scheduler | [orchestration.tf](../../../infra/orchestration.tf)、[submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) | 能读懂并排障编排链路 |
| 第 11 章 | 专家主题 | 全仓库 | 能评审平台演进方案 |
| 第 12–16 章 | 实验 / 自测 / 速查 / 术语 / 链接 | — | 动手验证并通过自测 |

**环境约定**：所有命令默认在仓库根目录执行，使用 Bash（Linux、macOS、WSL 或 Cloud Shell）。先导出与 [README](../../../README.md#快速开始开发环境) 一致的变量：

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET=$PROJECT_ID-lakehouse-$ENVIRONMENT
export REPO=${REGION}-docker.pkg.dev/${PROJECT_ID}/lakehouse
```

> 实验会创建真实的 GCP 资源并产生费用，请在个人测试项目中进行，学完后按第 12 章 Lab 9 清理。

**术语约定**：GSA = Google 服务账号（`xxx@project.iam.gserviceaccount.com`）；KSA = Kubernetes ServiceAccount；WI = Workload Identity；ILB = Internal LoadBalancer；PGA = Private Google Access；UBLA = Uniform Bucket-Level Access；DLQ = 死信队列；GMP = Google Cloud Managed Service for Prometheus。

---

## 第 1 章 平台总览与生产架构

### 1.1 从需求到平台边界

`data-lake-house` 的架构决策是"**托管优先、自托管面最小化**"（见 [docs/security.md](../../security.md) §1）。平台层的分工如下：

| 能力 | 托管服务 | 仓库中的定义位置 | 自托管部分 |
| --- | --- | --- | --- |
| 事件接入 | Pub/Sub（含 DLQ topic 与订阅） | [pubsub.tf](../../../infra/pubsub.tf) | 无 |
| 流处理 | Dataflow（Apache Beam） | [Makefile](../../../Makefile) `STREAM_ARGS` | 无 |
| 湖存储 | GCS + BigLake Metastore（Iceberg REST Catalog） | [storage.tf](../../../infra/storage.tf)、[bootstrap.sh](../../../scripts/bootstrap.sh) | 无 |
| 实时服务层 | GKE Standard（ClickHouse + Keeper） | [gke.tf](../../../infra/gke.tf)、`charts/clickhouse` | ClickHouse 自研 Chart |
| 批处理 | Dataproc Serverless（PySpark） | [orchestration.tf](../../../infra/orchestration.tf) | 无 |
| 编排 | Cloud Workflows + Cloud Scheduler | [orchestration.tf](../../../infra/orchestration.tf) | 无 |
| 网络 | VPC、子网、Cloud Router/NAT、ILB | [network.tf](../../../infra/network.tf)、`server.yaml` | 无 |
| 身份与密钥 | IAM、Workload Identity、Secret Manager | [iam.tf](../../../infra/iam.tf) | 无 |
| 镜像仓库与扫描 | Artifact Registry + Artifact Analysis | [storage.tf](../../../infra/storage.tf) | 无 |
| 可观测性 | Cloud Logging / Monitoring / Managed Prometheus | [monitoring.tf](../../../infra/monitoring.tf)、`podmonitoring.yaml` | 无 |

**核心设计原则**（贯穿全课程）：

1. **存储与计算分离**：bronze Parquet 与 Iceberg 表在 GCS 是事实源；ClickHouse 是可从 bronze 重建的派生层（90 天 TTL）。
2. **私有优先**：GKE 节点无公网 IP，ClickHouse 仅通过 Internal LB 暴露给同 VPC 的 Dataflow worker。
3. **无静态密钥**：服务账号只有 6 个、各司其职；ClickHouse 通过 Workload Identity 获取身份；数据库密码存 Secret Manager。
4. **不可变制品**：镜像 tag + digest 双锁定，禁止 `:latest`，CI 强制 CVE 门禁。
5. **低成本可演进**：单可用区 GKE（节省一个控制面管理费与节点副本）、通用池 Spot、GCS 自动降冷、Serverless 按需计费。

### 1.2 端到端生产架构图

```mermaid
flowchart LR
    subgraph EXT["外部 / 业务侧"]
        PROD["业务事件生产者"]
        BI["BI / 应用查询"]
        OPS["平台工程师<br/>gcloud / kubectl / terraform"]
    end

    subgraph GCP["GCP 项目（单 VPC: lakehouse-env-vpc）"]
        PS["Pub/Sub<br/>events-raw + DLQ topic/sub"]
        DF["Dataflow 流式作业<br/>lakehouse-env-stream-ingest"]
        DP["Dataproc Serverless<br/>bronze_to_iceberg / maintenance"]
        SCH["Cloud Scheduler<br/>daily-batch + weekly-maintenance"]
        WF["Cloud Workflows<br/>spark-batch"]
        GCS[("GCS lake 桶<br/>bronze / lakehouse / temp / deadletter / pipelines")]
        CAT["BigLake Metastore<br/>Iceberg REST Catalog"]
        SM["Secret Manager<br/>clickhouse-password 等 2 个 secret"]
        AR["Artifact Registry<br/>docker repo: lakehouse"]
        MON["Cloud Monitoring / Logging<br/>告警策略 + 日志"]
        subgraph GKE["GKE 私有集群 lakehouse（单可用区）"]
            NAT["Cloud NAT + Router"]
            subgraph GENERAL["节点池 general (Spot, e2-standard-2)"]
                SYS["系统组件 / 可选无状态负载"]
            end
            subgraph CHPOOL["节点池 clickhouse (n2-standard-4, 污点)"]
                CH["ClickHouse Server<br/>StatefulSet + PVC"]
                KP["ClickHouse Keeper<br/>StatefulSet"]
            end
            ILB["Internal LoadBalancer<br/>svc clickhouse:8123/9000"]
            GMP["GMP + PodMonitoring<br/>抓取 :9363/metrics"]
        end
    end

    PROD -->|publish JSON| PS
    PS -->|订阅拉取| DF
    DF -->|60s 窗口 Parquet| GCS
    DF -->|4s 批写入| ILB
    DF -->|解析失败| GCS
    PS -.->|5 次失败| PS
    ILB --> CH
    CH <-->|复制/DDL| KP
    CH -.->|元数据| GMP
    SCH -->|OAuth HTTP| WF
    WF -->|dataproc.batches.create| DP
    DP -->|MERGE INTO| GCS
    DP -->|REST| CAT
    CAT --- GCS
    BI -->|只读账号 reader| ILB
    OPS -->|authorized network| GKE
    GMP --> MON
    DF -.->|日志/指标| MON
    DF -->|secretAccessor| SM
    OPS -->|docker push + scan| AR
```

**读图要点**：

- 左侧只有两条进入路径：事件进 Pub/Sub、人进 GCP（经 IAM + authorized networks）。
- 所有存储面收敛到一个 GCS 桶，前缀隔离职责；ClickHouse 只与 GCS 桶的读权限、Keeper、Dataflow 有交互。
- 虚线（`-.->`）表示失败路径与旁路信号（死信、指标上报等），是排障与告警关注的方向；生产环境必须配置 `alert_notification_channel_ids` 才会真正收到通知。
- Artifact Registry 与 Secret Manager 属于"旁路平台服务"，部署期被使用，运行期只有 Dataflow 读 Secret、节点拉镜像。

### 1.3 网络拓扑与地址规划

仓库在 [network.tf](../../../infra/network.tf) 与 [variables.tf](../../../infra/variables.tf) 中给出了全部地址段：

| 网段 | 变量 | 默认值 | 用途 / 备注 |
| --- | --- | --- | --- |
| 节点子网 | `subnet_cidr` | `10.10.0.0/20` | 4094 个可用地址；Dataflow worker 也在同子网 |
| Pod 第二网段 | `pods_cidr` | `10.20.0.0/16` | VPC-native 别名 IP，约 65k Pod |
| Service 第二网段 | `services_cidr` | `10.21.0.0/20` | ClusterIP 与 ILB 内部转发地址 |
| 控制面私有网段 | `master_ipv4_cidr_block` | `172.16.0.0/28` | 仅内部路由可达，与 Pod/节点段不重叠 |
| ClickHouse 白名单 | `networkPolicy.allowedCidr` | `10.0.0.0/8` | 覆盖上述节点/Pod 段与 Dataflow worker |

```mermaid
flowchart TB
    subgraph VPC["VPC lakehouse-env-vpc（routing_mode=REGIONAL, 不自建子网）"]
        SUB["子网 lakehouse-env-subnet 10.10.0.0/20<br/>private_ip_google_access = true"]
        PODS["二级网段 pods 10.20.0.0/16"]
        SVC["二级网段 services 10.21.0.0/20"]
        ROUTER["Cloud Router lakehouse-env-router"]
        NATG["Cloud NAT lakehouse-env-nat<br/>AUTO_ONLY, ALL_SUBNETWORKS_ALL_IP_RANGES"]
        MASTER["GKE 控制面<br/>私有 172.16.0.0/28（另有受 authorized networks 限制的端点）"]
        NODES["GKE 节点（无公网 IP）"]
    end
    PGA["Google APIs（PGA 路径）<br/>GCS / Pub/Sub / Secret Manager / Artifact Registry / Logging"]
    INET["公网（Docker Hub 等）"]

    SUB --> PODS
    SUB --> SVC
    ROUTER --> NATG
    NODES --> SUB
    NODES -->|"10.10/20 与 10.20/16 别名路由"| MASTER
    NODES -->|"private_ip_google_access"| PGA
    NODES -->|"无公网 IP，经 NAT 出网"| NATG --> INET
```

**专家提示**：

- `auto_create_subnetworks = false` 是生产 VPC 的最低要求：显式管理每个子网与网段，避免自动子网与组织网段冲突。
- `routing_mode = "REGIONAL"` 让该 VPC 内所有子网共享路由表；跨区域扩展时无需改成 GLOBAL 即可在区域内互通，但跨区子网互访仍需合理的网段规划。
- 地址规划最怕重叠：若未来要把 Dataflow、Dataproc、另一个 GKE 集群接入同一 VPC，应提前预留 `10.10.0.0/16` 级别的空间，而不是只盯当前 `/20`。

### 1.4 两条主链路：热路径与批路径

**热路径（秒级）**：

1. 生产者向 `lakehouse-<env>-events-raw` 发布 JSON（契约见 README：`event_id`、`event_type`、`ts` 必填）。
2. Dataflow 从订阅 `lakehouse-<env>-events-stream` 拉取，字段校验失败写入 `gs://<bucket>/deadletter/events/`；超过 5 次投递失败进入 DLQ topic（`max_delivery_attempts = 5`，退避 1s–60s）。
3. 有效事件按 60s 窗口写 bronze Parquet（Zstd），同时按 4s 窗口批量写入 ClickHouse 的 `Distributed` 表入口；ClickHouse 用 `ReplicatedReplacingMergeTree` 做幂等去重（查询 `FINAL`）。
4. worker 通过 `--clickhouse_secret` 指定的秘密名从 Secret Manager 读取写入账号密码（对应 `lakehouse-streaming` 的 `secretAccessor` 绑定）。

**批路径（每日，幂等）**：

1. Cloud Scheduler（`15 2 * * *` UTC）用 `lakehouse-scheduler` SA 的 OAuth token 调用 Workflows 执行 API。
2. Workflows（以 `lakehouse-orchestrator` 身份运行）调用 `dataproc.v1.projects.locations.batches.create`，指定 `runtimeConfig.version = 2.3`、`environmentConfig.execution.serviceAccount = lakehouse-batch@...`，并传入 Iceberg Spark 属性与 `batch_args`（`--lookback-hours=24`）。
3. Workflows 每 30 秒轮询 `operations.get` 直到 `done`；失败时 `raise op.error`。
4. Dataproc 以 `lakehouse-batch` 身份读 bronze、通过 BigLake REST Catalog 对 `lakehouse.silver.events` 执行 `MERGE INTO`。每周日 `0 3 * * 0` 的调度复用同一个 worklow，只是换参数运行 `iceberg_maintenance.py`。

```mermaid
sequenceDiagram
    autonumber
    participant P as 生产者
    participant PS as Pub/Sub
    participant DF as Dataflow
    participant G as GCS 桶
    participant ILB as ClickHouse ILB
    participant CH as ClickHouse Server
    participant K as Keeper
    participant SCH as Cloud Scheduler
    participant WF as Cloud Workflows
    participant DP as Dataproc Serverless
    participant CAT as BigLake Catalog

    P->>PS: publish events-raw
    PS->>DF: 订阅 events-stream
    DF->>G: bronze/events 60s Parquet
    DF->>ILB: HTTP 8123 批量 INSERT
    ILB->>CH: 转发到 server Pod
    CH->>K: 协调日志 / 复制队列
    Note over DF: 解析失败 → deadletter/events
    SCH->>WF: POST executions（OAuth = scheduler SA）
    WF->>DP: batches.create（runtime SA = batch SA）
    loop 每 30s 轮询
        WF->>DP: operations.get
    end
    DP->>G: 读 bronze（lookback 24h）
    DP->>CAT: RESTCatalog MERGE INTO silver.events
    CAT-->>G: 元数据指向 lakehouse/ 下的数据/清单文件
```

### 1.5 故障域与影响面分析

```mermaid
flowchart TB
    subgraph ZONE["可用区 asia-east1-a（唯一故障域）"]
        CP["GKE 控制面"]
        NP1["general 节点池 1-3 节点 (Spot)"]
        NP2["clickhouse 节点池 1-3 节点 (非 Spot)"]
        PVCS["PD SSD 卷 premium-rwo"]
        SVC1["ClickHouse Pods + Keeper"]
    end
    subgraph REGION["区域级托管服务"]
        PS2["Pub/Sub（多副本）"]
        GCS2["GCS（区域桶 asia-east1）"]
        SM2["Secret Manager（auto 复制）"]
        DP2["Dataproc / Dataflow / Workflows"]
        AR2["Artifact Registry"]
        MON2["Cloud Monitoring / Logging"]
    end

    ZONE -.->|"可用区故障：集群与控制面不可用"| IMP1["实时查询中断<br/>批处理照常读写 GCS"]
    REGION -.->|"区域故障：数据面整体不可用"| IMP2["触发 DR 预案（见 11.4）"]
```

| 故障 | 影响 | 仓库中的缓解手段 | 残余风险 |
| --- | --- | --- | --- |
| ClickHouse Pod 崩溃 / 节点驱逐 | 单副本 dev 会中断查询；生产 2×2 副本可容忍 1 个 server Pod 丢失 | 多副本 + `ReplicatedReplacingMergeTree` + PDB + 节点 1 次只换 1 台 | 单副本 dev 无冗余 |
| Keeper 1 台故障 | 生产 3 副本仍有多数派（2/3）；dev 单副本会只读/不可写 | 生产 `keeper.replicas=3` | dev 环境可用性低 |
| ClickHouse 节点池耗尽（4 Pod 需更多节点） | Pod Pending | `clickhouse_max_nodes=3` 自动扩容；必要时调大上限 | 需按 requests 实算容量（见 4.5） |
| Spot 节点被回收 | general 池 Pod 重建 | 通用池自动伸缩 + 工作负载重调度；ClickHouse 池 **不使用 Spot** | general 池不适合有状态负载 |
| Dataflow 作业失败 | 实时链路中断，消息暂留 Pub/Sub 最多 7 天（`604800s`） | 修复后 `make stream-deploy`，Pub/Sub 保留期内不丢 | 依赖订阅保留期 |
| Pub/Sub 积压 | 实时延迟上升 | 告警 `stream_backlog`；调大 `STREAM_MAX_WORKERS` | 阈值需按业务定 |
| 可用区整体故障 | 单可用区 GKE 不可用；Pub/Sub、GCS 等区域服务仍可用 | 还在带内（in-region）可重建；无跨区自动切换 | 这是"单可用区省成本"的显式取舍 |
| Secret 被误删/轮换错误 | Dataflow 写 ClickHouse 失败 | 保留旧版本用于回滚；`gcloud secrets versions disable` 而非销毁 | 需按 runbook 操作 |
| Terraform state 丢失/损坏 | 基础设施失控 | 生产必须迁移 GCS 远端并开启版本化（[backend.tf.example](../../../infra/backend.tf.example)） | 本地 state 是单点 |

### 1.6 环境策略

仓库用**同一套 Terraform + Helm Chart** 通过变量与 overlay 区分环境，而不是复制两份代码：

| 维度 | dev（默认值） | prod（建议覆盖） | 来源 |
| --- | --- | --- | --- |
| 命名 | `lakehouse-dev-*` / 桶 `<project>-lakehouse-dev` | `lakehouse-prod-*` | `name_prefix = "lakehouse-${var.environment}"` |
| 集群删除保护 | `false` | `true`（销毁前手动改回） | `deletion_protection` |
| 控制面白名单 | `0.0.0.0/0`（默认，仅限实验） | 办公网/VPN 出口 `/32` | `master_authorized_cidrs` |
| 通用节点池 Spot | `true` | 建议 `false` | `general_spot` |
| ClickHouse 节点池 | 1 节点起步 | ≥ 2 节点起步，按 requests 核算 | `clickhouse_min_nodes` |
| ClickHouse 规格 | 1 shard × 1 replica，Keeper 1 | 2 shard × 2 replica，Keeper 3 | `values-prod.yaml` |
| PDB / PodMonitoring | 关闭 | 开启（`minAvailable: 2`，30s 抓取） | `values-prod.yaml` |
| ILB 来源限制 | 无 | `10.0.0.0/8` | `loadBalancerSourceRanges` |
| 告警通知 | 可为空 | 必须填写渠道 ID | `alert_notification_channel_ids` |
| Remote state | 可选 | 必须 GCS 后端 + 版本化 | `backend.tf` |

```mermaid
flowchart LR
    DEV["dev 环境<br/>同一 GCP 项目内<br/>lakehouse-dev-*"] -->|"PR 评审 + CI 全绿"| GATE{"上线门禁<br/>docs/security.md §7 清单"}
    GATE -->|"terraform.tfvars(prod)"| PROD["prod 环境<br/>建议独立 GCP 项目 + 独立 state 目录"]
    GATE -->|"values-prod.yaml"| PROD
    DEV -.->|"共享镜像 digest 与 CI 门禁"| PROD
    PROD -->|"deletion_protection=true"| GUARD["防误删护栏"]
    PROD -->|"alert_notification_channel_ids"| ONCALL["值班通知"]
```

**专家提示：变量隔离 ≠ 安全隔离。** 在同一项目里用 `environment=dev/prod` 区分，可以让 dev 的 `lakehouse-streaming` 服务账号拥有整个项目级的 `dataflow.worker` 等角色，但它不会自动隔离 prod 的 GCS 桶——因为 `roles/storage.objectAdmin` 是**桶级**绑定，这一点很好；但 `roles/dataflow.worker`、`roles/dataproc.worker` 等是**项目级**，dev 与 prod 共享。真正的生产隔离应当**每个环境一个 GCP 项目（或至少一个文件夹）**，各自 apply 独立 state；本仓库的变量化设计适合教学与小团队起步，扩展到组织级时应升级为目录/工作区拆分（见 11.3、11.9）。

### 1.7 第 1 章自检

1. 为什么 ClickHouse 的 Service 必须是 Internal LoadBalancer 而不是 ClusterIP？（答：Dataflow worker 在 GKE 集群外、但同 VPC 内，ClusterIP 不可达；ILB 分配 VPC 内部地址。）
2. `master_ipv4_cidr_block` 为什么不能与 `pods_cidr` 重叠？（答：VPC 路由冲突；GKE 会校验报错。）
3. 可用区 `asia-east1-a` 故障时，哪些数据仍安全？（答：GCS、Pub/Sub 中数据在区域级托管服务中；ClickHouse PVC 为单区 zonal PD，区域内其他区不可自动挂载。）

---

## 第 2 章 Terraform 工程化：从 HCL 基础到生产模式

### 2.1 HCL 基础速览

```hcl
# 变量：带类型、描述、默认值；生产用 terraform.tfvars 或 -var 覆盖
variable "zone" {
  description = "GKE 单可用区"
  type        = string
  default     = "asia-east1-a"
}

# 本地值：组合命名、避免重复
locals {
  name_prefix = "lakehouse-${var.environment}"
  bucket_name = var.bucket_name != "" ? var.bucket_name : "${var.project_id}-${local.name_prefix}"
}

# 输出：供其他模块、脚本、CI 引用
output "cluster_name" { value = google_container_cluster.lakehouse.name }

# 资源：类型.名称 { 参数 }；引用其他资源属性即建立隐式依赖
resource "google_compute_subnetwork" "subnet" {
  name                     = "${local.name_prefix}-subnet"
  ip_cidr_range            = var.subnet_cidr
  private_ip_google_access = true
}

# 可重复资源：for_each 优于 count（键稳定，增删不引起下标漂移）
resource "google_project_service" "apis" {
  for_each = toset(local.required_apis)
  project  = var.project_id
  service  = each.value
}

# 条件资源：dynamic 块 + 空列表技巧
dynamic "binary_authorization" {
  for_each = var.enable_binary_authorization ? [1] : []
  content { evaluation_mode = "PROJECT_SINGLETON_POLICY_ENFORCE" }
}
```

### 2.2 `infra/` 文件导览

| 文件 | 职责 | 关键资源 |
| --- | --- | --- |
| [versions.tf](../../../infra/versions.tf) | Terraform/provider 版本约束与服务默认值 | `required_version >= 1.6.0`、`google ~> 6.0`、注释掉的 `backend "gcs"` |
| [main.tf](../../../infra/main.tf) | `locals`（命名/桶名/API 列表/主题与 Secret 名）+ API 启用 | `google_project_service.apis`（15 个 API） |
| [variables.tf](../../../infra/variables.tf) | 全部输入变量（含生产化开关） | 区域/网段/节点池/告警/保留策略等 |
| [network.tf](../../../infra/network.tf) | VPC、子网（含第二网段）、Router、NAT | 4 个 `google_compute_*` 资源 |
| [storage.tf](../../../infra/storage.tf) | 数据桶（UBLA/PAP/版本化/4 条生命周期）、Artifact Registry、2 个 Secret | 4 个资源 |
| [pubsub.tf](../../../infra/pubsub.tf) | 业务 topic + DLQ topic + 流式订阅（死信/退避）+ DLQ 订阅 | 4 个资源 |
| [iam.tf](../../../infra/iam.tf) | 6 个服务账号 + 项目/桶/Secret/SA 级绑定 | 6 个 SA + 20 个绑定 |
| [gke.tf](../../../infra/gke.tf) | GKE 集群 + `general` / `clickhouse` 两个节点池 | 3 个资源 |
| [orchestration.tf](../../../infra/orchestration.tf) | Iceberg/Spark 属性组装、Workflow、两个 Scheduler Job | 3 个资源 |
| [monitoring.tf](../../../infra/monitoring.tf) | DLQ 与订阅积压两条告警策略 | 2 个资源 |
| [outputs.tf](../../../infra/outputs.tf) | 17 个输出：桶、集群、kubeconfig 命令、SA、Secret ID、镜像仓库前缀等 | 供 `Makefile` 与人工使用 |
| [backend.tf.example](../../../infra/backend.tf.example) | GCS 远端 state 示例与 4 步操作注释 | 复制为 `backend.tf` |
| [terraform.tfvars.example](../../../infra/terraform.tfvars.example) | 生产必改项与容量注释 | 复制为 `terraform.tfvars` |
| [.terraform.lock.hcl](../../../infra/.terraform.lock.hcl) | provider 6.50.0 的版本与多平台哈希锁定 | 必须提交到 Git |

### 2.3 命名与 `locals`

[main.tf](../../../infra/main.tf) 的 `locals` 是整个仓库的唯一命名源：

```hcl
locals {
  name_prefix = "lakehouse-${var.environment}"
  bucket_name = var.bucket_name != "" ? var.bucket_name : "${var.project_id}-${local.name_prefix}"

  topic_events             = "${local.name_prefix}-events-raw"
  topic_dlq                = "${local.name_prefix}-events-dlq"
  subscription             = "${local.name_prefix}-events-stream"
  subscription_dlq         = "${local.name_prefix}-events-dlq-sub"
  clickhouse_secret        = "${local.name_prefix}-clickhouse-password"
  clickhouse_reader_secret = "${local.name_prefix}-clickhouse-reader-password"
}
```

- **为什么重要**：`monitoring.tf` 用 `local.subscription_dlq` / `local.subscription` 构造告警过滤器；`orchestration.tf` 用 `local.name_prefix` 命名 workflow；`gke.tf` 用 `local.name_prefix` 命名 VPC。改环境名会一致地改所有资源名。
- **桶名规则**：`<project_id>-lakehouse-<environment>` 天然全局唯一（GCS 桶名全局唯一），`bucket_name` 变量可覆盖。
- **`required_apis` 列表**：artifactregistry、biglake、bigquery、cloudscheduler、compute、container、containeranalysis、containerscanning、dataflow、dataproc、iam、pubsub、secretmanager、storage、workflows 共 15 个。注释点题："托管服务承担补丁责任，是控制 CVE 暴露面的第一层。"

### 2.4 变量、输出与引用

- **变量分层**：基础设施形状（网段、节点池、保留策略）放在 `variables.tf` 并给默认值；环境差异放 `terraform.tfvars`；一次性覆盖用 `-var`（`Makefile` 的 `TF_VARS` 只传 6 个：`project_id`、`region`、`zone`、`environment`、`bucket_name`、`cluster_name`，其余用默认值或 tfvars）。
- **输出面向自动化**：`outputs.tf` 的 `get_credentials_command` 与 `dataflow_subnetwork` 让脚本无需拼字符串；`catalog_warehouse` 输出 `bl://projects/<p>/catalogs/<id>`，与 `bootstrap.sh` 的 `--default-location gs://<bucket>/lakehouse` 及 `orchestration.tf` 的 `local.catalog_warehouse` 必须保持一致。
- **跨资源引用**：`orchestration.tf` 中 `main_python_file_uri = "gs://${google_storage_bucket.lake.name}/pipelines/..."` 直接引用桶资源，因此 Terraform 会先建桶再建 workflow，且重命名桶时引用自动跟随。
- **隐式依赖链示例**：`google_container_cluster.lakehouse` 引用 `google_compute_network.vpc.id` → 先建 VPC；节点池引用 `google_container_cluster.lakehouse.id` 与 `google_service_account.nodes.email` → 先建集群与 SA；`orchestration.tf` 引用 `google_service_account.batch.email` → 先建 SA。

### 2.5 `for_each`、`dynamic` 与 `depends_on`（API 启用时序）

**API 启用**是 GCP 上 Terraform 最常见的首次 apply 失败原因：资源在 API 启用前创建会报 `API not enabled`。本仓库采用**粗粒度等待**方案：

```hcl
resource "google_project_service" "apis" {
  for_each                   = toset(local.required_apis)
  project                    = var.project_id
  service                    = each.value
  disable_dependent_services = false   # 销毁时不级联禁用其他服务
  disable_on_destroy         = false   # 销毁基础设施时不关闭 API
}

resource "google_compute_network" "vpc" {
  # ...
  depends_on = [google_project_service.apis]
}
```

- `disable_on_destroy = false` 很关键：否则 `make tf-destroy` 会关掉 GCS/Container API，导致后续重建极慢且可能影响同项目其他资源。
- `depends_on = [google_project_service.apis]` 是**等全部 15 个 API**，粒度较粗但简单可靠。进阶做法：`depends_on = [google_project_service.apis["container.googleapis.com"]]`，让每个资源只等自己需要的 API，可缩短首次 apply 时间。
- **`for_each` 优于 `count`**：`toset(local.required_apis)` 后资源地址是 `google_project_service.apis["storage.googleapis.com"]`，增删 API 不会导致其他 API 被重建。
- **`dynamic` 块用于可选嵌套块**：`gke.tf` 的 `binary_authorization` 用 `for_each = var.enable_binary_authorization ? [1] : []`；`master_authorized_networks_config` 用 `dynamic "cidr_blocks"` 遍历 `var.master_authorized_cidrs`。注意 `cidr_blocks` 的 `display_name` 固定为 `"admin"`，多条 CIDR 时名称重复不影响功能，但审计时不够直观，可改为 `cidr_blocks.key` 或索引。

### 2.6 Provider 版本锁定与 lock 文件

```hcl
terraform {
  required_version = ">= 1.6.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}
```

- `~> 6.0` 允许 `>= 6.0.0, < 7.0.0` 的次版本升级；实际解析版本由 [.terraform.lock.hcl](../../../infra/.terraform.lock.hcl) 固定为 **6.50.0**（含 14 个平台/来源哈希）。**lock 文件必须提交**，否则不同工程师 `terraform init` 可能拿到不同的次版本，产生行为差异。
- 升级 provider 的正确流程：改 `versions.tf` 约束或在同约束下 `terraform init -upgrade` → 审阅 lock 文件 diff → 在 dev 跑 `make tf-plan` 检查 schema 变更（本仓库已用 6.50.0 通过 `terraform validate`）→ 再合入。
- 6.x 版本要点：`google_container_cluster.deletion_protection` 需显式给出（仓库通过变量传入）；`google_workflows_workflow` 也有 `deletion_protection`（仓库显式 `false`）；`google_storage_bucket` 的 `force_destroy`、`public_access_prevention`、`uniform_bucket_level_access` 均为顶层字段。
- CI 中 `hashicorp/setup-terraform@v3` 固定 `terraform_version: "1.14.3"`，`terraform init -backend=false -input=false` 后 `validate`，不访问远端 state、不需要凭据。

### 2.7 远端 state 与状态锁

本地 state 是单点：丢失后 Terraform 不知道已有资源，plan 会尝试重建；多人并行 apply 会互相覆盖。生产按 [backend.tf.example](../../../infra/backend.tf.example) 操作：

```bash
# 1) 创建 state 桶（建议与业务桶不同名、开启版本化，最好放独立项目）
gcloud storage buckets create gs://<your-tfstate-bucket> --location=asia-east1 --uniform-bucket-level-access
gcloud storage buckets update gs://<your-tfstate-bucket> --versioning

# 2) 复制示例为 backend.tf 并替换 bucket
cp infra/backend.tf.example infra/backend.tf

# 3) 迁移本地 state 到 GCS（保留前缀 data-lake-house）
terraform -chdir=infra init -migrate-state
terraform -chdir=infra state list | head
```

```hcl
terraform {
  backend "gcs" {
    bucket = "<your-tfstate-bucket>"
    prefix = "data-lake-house"
  }
}
```

- **状态锁**：GCS 后端通过桶内 `.tflock` 对象实现锁；若另一个 apply 正在进行，第二个会报 `Error acquiring the state lock` 并显示持有者信息。不要手动删除锁对象，除非确认进程已死。
- **版本化**：state 桶开启版本化后，误操作可通过旧 generation 恢复 state 文件。
- **敏感值**：本仓库把密码排除在 Terraform 之外——`storage.tf` 只创建**空 Secret 容器**，版本由 `bootstrap.sh` 注入；因此 state 里不含密码明文。若未来用 `random_password` 生成密码，密码会进入 state，届时应把 state 桶视为高敏感资产并启用 CMEK + 最小权限。

### 2.8 plan / apply / 漂移 / 销毁安全

| 操作 | 仓库命令 | 你需要知道的细节 |
| --- | --- | --- |
| 初始化 | `make tf-init` | `terraform -chdir=infra init`；下载 provider、写/校验 lock |
| 计划 | `make tf-plan` | 依赖 `tf-init`；`plan $(TF_VARS) -out=tfplan`，产物 `infra/tfplan` |
| 应用 | `make tf-apply` | 依赖 `tf-init` 且 `-auto-approve`；**生产应改为审阅 `tfplan` 后 `terraform -chdir=infra apply tfplan`** |
| 销毁 | `make tf-destroy` | 不带 `-auto-approve`，会交互确认 |
| 漂移检测 | 手动 `make tf-plan` | 定时任务执行 plan，非空 plan 即有漂移（Console 改配置、手工加 IAM 等） |
| 格式化 | `make lint` / `terraform fmt -check -recursive` | CI 强制 |

**销毁安全（必读）**：

1. **数据桶**：`force_destroy = false` 意味着 Terraform **不会**在桶非空时删除它——`terraform destroy` 会在桶资源上报错并中止，从而保护 bronze/lakehouse 数据不被误清。要真正销毁需先人工清空桶（谨慎！）或从 state 中移除桶资源后再 destroy。
2. **GKE 集群**：生产 `deletion_protection = true` 时 destroy 直接失败；必须先将该变量改回 `false` 并 apply，再 destroy。
3. **Secret**：`storage.tf` 创建的 secret 容器本身可被 destroy，但里面的密码版本随之消失；若要保留密码，先备份到密码库。
4. **API 不会关**：`disable_on_destroy = false`，销毁后 API 仍启用，重建更快。
5. **顺序**：destroy 会按依赖反序删除（workflow → scheduler → cluster → node pool → subnet → vpc；IAM 绑定与 SA）；桶因 `force_destroy=false` 成为"锚点"。

### 2.9 敏感值与 `terraform.tfvars`

- `terraform.tfvars` 不应包含真正的密钥；本仓库的 tfvars 只有项目 ID、区域、网段白名单、容量参数、通知渠道 ID。
- 注意 **`terraform.tfvars` 会被自动加载**，而 `terraform.tfvars.example` 不会；`Makefile` 的 `TF_VARS` 与 tfvars 同时存在时，**命令行 `-var` 优先于 tfvars**。这意味着你用 `make tf-plan ENVIRONMENT=dev` 时，即使 tfvars 写了 `environment = "prod"`，命令行也会覆盖它——审阅 plan 时务必确认资源名前缀。
- 敏感变量（如果未来引入）应声明 `sensitive = true`，并通过 `TF_VAR_xxx` 环境变量或 Secret Manager 注入 CI，而不是写进 tfvars。
- 输出中若引用敏感值需加 `sensitive = true`；本仓库 17 个输出都不含密钥（`clickhouse_secret_id` 只是 secret 名称，不是值）。

### 2.10 资源依赖图与 CI 计划流

```mermaid
flowchart TB
    API["google_project_service.apis<br/>for_each 15 个 API"]
    VPC["VPC"] --> SUB["子网 + 2 个第二网段"]
    SUB --> NAT["Router + Cloud NAT"]
    API --> VPC
    API --> BUCKET["GCS 桶（UBLA/PAP/版本化/生命周期）"]
    API --> AR["Artifact Registry 仓库"]
    API --> SEC["Secret Manager x2（空容器）"]
    API --> PS["Pub/Sub topic x2 + subscription x2"]
    API --> CLUSTER["GKE 集群（Dataplane V2 / WI / 私有节点）"]
    SUB --> CLUSTER
    CLUSTER --> NP["节点池 general + clickhouse"]
    SANODES["SA lakehouse-nodes"] --> NP
    API --> SAs["6 个服务账号"]
    BUCKET --> BIAM["桶级 IAM：streaming/batch admin, orchestrator/clickhouse viewer"]
    SEC --> SIAM["Secret 级 IAM：streaming secretAccessor"]
    SAs --> PIAM["项目级 IAM 绑定 x13"]
    SAs --> SA_IAM["SA 级 IAM：orchestrator actAs batch；scheduler actAs orchestrator；WI clickhouse"]
    CLUSTER --> MONP["PodMonitoring（由 Helm 创建，非 TF）"]
    API --> ALERT["Cloud Monitoring 告警策略 x2"]
    PS --> ALERT
    SAs --> WF["Cloud Workflows + 2 个 Scheduler"]
    PS --> WF
```

```mermaid
sequenceDiagram
    autonumber
    participant DEV as 工程师 / PR
    participant CI as GitHub Actions (ci.yml)
    participant TF as Terraform (本地或流水线)
    participant GCS as GCS state 桶
    participant GCP as GCP API

    DEV->>CI: push / pull_request
    CI->>CI: 单测 → pip-audit → terraform fmt → init -backend=false → validate → helm lint/template → check-images
    CI-->>DEV: 全绿才允许合并
    DEV->>TF: make tf-plan（读取 TF_VARS，按需 tfvars）
    TF->>GCS: 读取 state + 获取 tflock
    TF->>GCP: 只读刷新 + 生成 plan 文件
    TF-->>DEV: 人工审阅：新增/修改/销毁清单 + 资源名前缀
    DEV->>TF: terraform -chdir=infra apply tfplan（生产推荐）
    TF->>GCS: 写回 state（generation 递增，释放锁）
    TF-->>DEV: outputs 更新（如 get_credentials_command）
    DEV->>GCP: make bootstrap / make kubeconfig / make helm-install
```

### 2.11 模块 vs 根模块布局（演进方向）

当前仓库是**单根模块**（`infra/` 一个 module，全部资源平铺）。它的优点：无跨模块引用成本、plan 一次性看全、与课程/小团队匹配。缺点是：apply 影响面大、无法按组件独立演进、多环境需复制目录或使用不同 tfvars/state。

| 布局 | 适用 | 代价 |
| --- | --- | --- |
| 单根模块（现状） | 单环境起步、教学、POC | 改动互相牵连；无独立生命周期 |
| 根模块 + 子模块（`modules/network`、`modules/gke`、`modules/iam`、`modules/storage`） | 多环境复用、团队分工 | 需要设计输入/输出接口、`depends_on` 跨模块传递 |
| 每环境一目录（`envs/dev`、`envs/prod`），调用同一组子模块 | 推荐的生产形态 | 文件更多；需要 Terragrunt 或脚本编排 |

```hcl
# 未来的子模块调用示例（演进方向，非当前仓库文件）
module "network" {
  source      = "../../modules/network"
  project_id  = var.project_id
  region      = var.region
  environment = var.environment
}

module "gke" {
  source       = "../../modules/gke"
  network      = module.network.vpc_id
  subnetwork   = module.network.subnet_id
  pods_range   = module.network.pods_range_name
  services_range = module.network.services_range_name
}
```

### 2.12 第 2 章自检

1. `google_project_iam_member` 与 `google_project_iam_binding` 的区别？（答：`_member` 是增量、不夺权；`_binding` 是权威、会移除未列出的同角色成员。共享角色绝不能使用 `_binding`，否则会清掉其他资源授予的同角色成员。）
2. `disable_on_destroy = false` 的作用？（答：销毁基础设施时不关闭已启用的 GCP API，避免重建慢和影响同项目其他资源。）
3. 为什么 lock 文件必须提交？（答：锁定 provider 精确版本与校验和，保证所有环境 `init` 结果一致且可复现。）
4. `force_destroy = false` 的桶在 `terraform destroy` 时会怎样？（答：若桶非空，删除桶资源会失败并报错，destroy 中止——这是对数据的保护，不是 bug。）

---

## 第 3 章 GCP 网络与 GKE 生产架构

### 3.1 VPC-native 集群与第二网段

[gke.tf](../../../infra/gke.tf) 的关键几行：

```hcl
resource "google_container_cluster" "lakehouse" {
  networking_mode   = "VPC_NATIVE"
  datapath_provider = "ADVANCED_DATAPATH"   # Dataplane V2，原生支持 NetworkPolicy

  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }
}
```

- **VPC-native（别名 IP）** 是当前默认且唯一推荐模式：Pod IP 直接从子网的二级网段分配，Service IP 从第二个二级网段分配。GKE 会自动创建防火墙规则，让 Pod 与节点在 VPC 路由层面直接互通——这也是为什么同 VPC 的 Dataflow worker（在 `10.10.0.0/20` 子网）可以直达 ClickHouse Pod（`10.20.0.0/16`）经 ILB 暴露的地址。
- **网段容量**：`pods_cidr = 10.20.0.0/16` 约 65,536 个地址；GKE 默认每个节点按最大 Pod 数（默认 110）预分配 /24 块，因此 `/16` 最多支持约 256 个节点级别的 Pod 分配（实际取 min(节点数 × 每节点 /24 块, 可用 /24 数)）。当前 `max_nodes` 很小，容量充足；若将来把 `general_max_nodes` 调到上百，需要先重算 Pod 网段。
- **Service 网段** `/20` 约 4,094 个 Service 地址，对单集群足够；ILB 的内部转发地址也来自此段。
- **命名必须与子网一致**：`ip_allocation_policy` 引用的是 [network.tf](../../../infra/network.tf) 中 `secondary_ip_range { range_name = "pods" }` 与 `"services"`，两边改名必须同步，否则 plan 会报"secondary range not found"。

### 3.2 私有节点、Cloud NAT 与 Private Google Access

```hcl
resource "google_compute_subnetwork" "subnet" {
  private_ip_google_access = true
  secondary_ip_range { range_name = "pods"     ip_cidr_range = var.pods_cidr }
  secondary_ip_range { range_name = "services" ip_cidr_range = var.services_cidr }
}

resource "google_compute_router_nat" "nat" {
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"
  log_config { enable = false filter = "ERRORS_ONLY" }
}
```

| 流量类型 | 目标 | 走哪条路 | 说明 |
| --- | --- | --- | --- |
| 拉取 Artifact Registry 镜像 | `*.pkg.dev` / `*.gcr.io` | PGA（Google API 专用路由） | 需 `private_ip_google_access=true`；节点 SA 需 `roles/artifactregistry.reader` |
| 拉取 Docker Hub 镜像（默认 values） | `registry-1.docker.io`、`auth.docker.io` | Cloud NAT | 镜像同步到 Artifact Registry 后可去掉此依赖（见第 8 章） |
| 写入 Cloud Logging / Monitoring / Secret Manager | Google API | PGA | 节点与 Dataflow 均通过 Google 内部路由 |
| `kubectl` 访问控制面 | GKE API 端点 | 公网/专线 + `master_authorized_networks` | 见 3.3 |
| Dataflow worker → ClickHouse ILB | `10.10.0.0/20` 内的 ILB 地址 | 同 VPC 内网路由 | 不经 NAT、不出公网 |
| Pod → 外部非 Google 地址 | 互联网 | Cloud NAT（AUTO_ONLY 自动分配 IP） | 若不需要出公网可关闭 NAT（但默认 values 的镜像拉取会失败） |

```mermaid
flowchart LR
    subgraph GKE["GKE 私有节点（无 external IP）"]
        POD["Pod（Pod IP 10.20.x.x）"]
        KUBE["kubelet / 系统组件"]
    end
    META["GKE Metadata Server<br/>（Workload Identity 拦截 169.254.169.254）"]
    CTRL["GKE 控制面<br/>私有 IP 172.16.0.x / 公共端点"]
    PGA["Private Google Access 路由<br/>*.googleapis.com / *.pkg.dev"]
    NAT["Cloud NAT（AUTO_ONLY）"]
    NET["公网：Docker Hub 等"]

    POD -->|"metadata.google.internal"| META
    POD -->|"Google API（GCS/Secret/Logging）"| PGA
    KUBE -->|"pkg.dev 拉镜像"| PGA
    KUBE -->|"Docker Hub 拉镜像"| NAT --> NET
    POD -->|"任意非 Google 出站"| NAT
    KUBE -->|"HTTPS 443 + OAuth"| CTRL
    ADMIN["工程师 kubectl"] -->|"来源 IP 必须在 master_authorized_cidrs"| CTRL
```

- `log_config { enable = false }` 是为了省成本；排障 NAT 问题时临时改 `enable = true` 并配合 `filter = "ALL"` 或用 `ERRORS_ONLY` + Cloud Logging 查询 `resource.type="nat_gateway"`。
- Cloud NAT 的常见坑：`AUTO_ONLY` 会按需分配外部 IP，但没有"每个实例固定 IP"；如果下游有 IP 白名单需求需改为 `MANUAL_ONLY` 并预留静态地址。

### 3.3 私有控制面与 master authorized networks

```hcl
private_cluster_config {
  enable_private_nodes    = true
  enable_private_endpoint = false
  master_ipv4_cidr_block  = var.master_ipv4_cidr_block
}

master_authorized_networks_config {
  dynamic "cidr_blocks" {
    for_each = var.master_authorized_cidrs
    content { cidr_block = cidr_blocks.value display_name = "admin" }
  }
}
```

- `enable_private_nodes = true`：节点只有内部 IP；控制面与节点之间通过 `172.16.0.0/28` 的私有 VPC 对等/路由通信。
- `enable_private_endpoint = false`：**控制面仍然有一个公网端点**，只是只接受 `master_authorized_cidrs` 白名单来源的连接。默认值是 `["0.0.0.0/0"]`——对 dev 方便，对生产是**必须改掉的高风险默认值**。
- 生产 tfvars 应写办公网/VPN 出口固定 IP，例如 `master_authorized_cidrs = ["203.0.113.10/32"]`（见 [terraform.tfvars.example](../../../infra/terraform.tfvars.example)）。如果你希望彻底无公网端点，设 `enable_private_endpoint = true`，然后用堡垒机/Cloud Shell 的私有连通（如 IAP 隧道 + 私有节点）执行 `kubectl`；本仓库未启用该模式，因为会阻断普通 `make kubeconfig` 流程。
- 验证命令：

```bash
gcloud container clusters describe lakehouse --zone "$ZONE" --project "$PROJECT_ID" \
  --format="yaml(privateClusterConfig, masterAuthorizedNetworksConfig, masterIpv4CidrBlock)"
```

### 3.4 Dataplane V2 与 NetworkPolicy

- `datapath_provider = "ADVANCED_DATAPATH"` 即 **GKE Dataplane V2**：基于 Cilium/eBPF 的容器网络数据面，替代 kube-proxy 的 iptables 路径，**原生执行 Kubernetes NetworkPolicy**（无需额外安装 Calico），还附带网络日志与更低的转发延迟。
- 在 Dataplane V2 下，`NetworkPolicy` 由节点上的 eBPF 程序执行；策略是**白名单**语义：一旦某 Pod 被某条策略的 `policyTypes: [Ingress]` 选中，只有显式允许的来源与端口才能进入。
- 仓库中 NetworkPolicy 由 Helm Chart 创建（`charts/clickhouse/templates/networkpolicy.yaml`），而非 Terraform——因为它与工作负载同生命周期。

```mermaid
flowchart TB
    subgraph CLUSTER["GKE 集群（Dataplane V2）"]
        subgraph NSLK["namespace: lakehouse"]
            SERVER["clickhouse-server Pods<br/>标签 app.kubernetes.io/name=clickhouse<br/>component=server"]
            KEEPER["clickhouse-keeper Pods<br/>component=keeper"]
        end
        OTHER["其他 namespace 的 Pod"]
    end
    DATAFLOW["Dataflow workers<br/>10.10.0.x"]
    BI["BI / 堡垒机<br/>10.0.0.0/8 内"]
    INET["公网来源"]

    DATAFLOW -->|"TCP 8123/9000 允许（ipBlock 10.0.0.0/8）"| SERVER
    BI -->|"TCP 8123 允许"| SERVER
    SERVER -->|"TCP 8123/9000/9009/9010 允许（同 release Pod）"| SERVER
    SERVER -->|"TCP 9181/9234 允许（同 release Pod）"| KEEPER
    OTHER -->|"Pod IP 在 10.20.0.0/16，属 10.0.0.0/8 → 规则同样放行"| SERVER
    OTHER -->|"默认拒绝（Keeper 只允许同 release Pod）"| KEEPER
    INET -->|"默认拒绝（且 Service 是 ILB，公网不可达）"| SERVER
```

**策略细节解读**（对应 `networkpolicy.yaml`）：

- Server 入站规则 1：`from: podSelector` 匹配 `app.kubernetes.io/name=clickhouse` 且 `app.kubernetes.io/instance=<release>` 的所有 Pod（同 release 内的 server 相互复制/分布式查询），端口 8123、9000、9009、9010（`interserver` 与分布式查询端口）。
- Server 入站规则 2：`from: ipBlock cidr: 10.0.0.0/8`，端口 8123、9000、9009。默认覆盖节点子网、Pod 网段与 Dataflow 子网。
- Keeper 入站：仅允许同 release Pod 访问 9181（client）与 9234（raft），**不接受 VPC 网段直连**——Keeper 只服务于 ClickHouse 集群。
- 运维注意：若你把 `allowedCidr` 收紧到 `10.10.0.0/20`（仅 Dataflow 子网），需要确认 ILB 到 Pod 的源地址是否保持客户端源 IP（GKE ILB 通常保留客户端源 IP，但 DNAT/策略路由场景下有例外）。最稳妥的做法是**在 dev 用 `kubectl` 从 Dataflow 子网内实测**，或在 ClusterIP 服务前坚持保留 `10.0.0.0/8`。
- 没有出站（Egress）策略：ClickHouse 默认允许出站（到 Keeper、GCS 元数据服务、日志），这是有意简化；高合规场景可增加 `policyTypes: [Ingress, Egress]` 并显式放行 DNS（53）、Keeper、metadata server。
- **重要边界（必须理解）**：`ipBlock: 10.0.0.0/8` 也覆盖了集群 Pod 网段 `10.20.0.0/16`，因此**集群内任何 namespace 的 Pod**都能命中这条规则访问 server 的 8123/9000/9009。真正的"集群内组件专用"隔离只对 Keeper 成立了（Keeper 只允许同 release Pod）。若要对 server 做到 namespace 级隔离，应把 `allowedCidr` 收紧到**节点子网 + Dataflow 子网**（如 `10.10.0.0/20`，或再加节点池 Pod 的 /24 段），并确认 ILB 转发时保留的源地址；否则就应把集群内的访问控制交给 Kubernetes RBAC/认证（8123 端口的用户名密码仍是必需的）。

### 3.5 节点池设计：污点、Spot、自动伸缩、升级设置

| 属性 | general 池 | clickhouse 池 |
| --- | --- | --- |
| 机型 / 变量 | `general_machine_type = e2-standard-2` | `clickhouse_machine_type = n2-standard-4` |
| 自动伸缩 | `general_min_nodes=1` ~ `general_max_nodes=3` | `clickhouse_min_nodes=1` ~ `clickhouse_max_nodes=3` |
| Spot | 默认 `true`（`general_spot`） | 固定 `false` |
| 标签 | `app=lakehouse` | `app=lakehouse` + `workload=clickhouse` |
| 污点 | 无 | `workload=clickhouse:NO_SCHEDULE` |
| 磁盘 | 50GB `pd-balanced` | 50GB `pd-balanced` |
| 镜像 / 启动 | `COS_CONTAINERD` + Secure Boot + Integrity Monitoring | 同左 |
| 节点 SA | `lakehouse-nodes` + `GKE_METADATA` | 同左 |
| 管理 | `auto_repair=true`、`auto_upgrade=true` | 同左 |
| 升级策略 | `SURGE`, `max_surge=1`, `max_unavailable=0` | `SURGE`, `max_surge=1`, `max_unavailable=0` |

```mermaid
flowchart LR
    POD["ClickHouse Pod 模板<br/>nodeSelector: workload=clickhouse<br/>toleration: workload=clickhouse:NoSchedule"] -->|"只有 clickhouse 节点池带该污点/标签"| NPCH["clickhouse 节点池<br/>n2-standard-4 / 非 Spot"]
    OTHERPOD["普通 Pod（无 toleration）"] -->|"无法容忍污点 → 不会调度到 clickhouse 池"| NPGEN["general 节点池<br/>e2-standard-2 / Spot"]
    NPCH -->|"requests 未满足 / HPA 扩容"| CA1{"cluster autoscaler<br/>1 ≤ nodes ≤ 3"}
    NPGEN --> CA2{"cluster autoscaler<br/>1 ≤ nodes ≤ 3"}
    CA1 -->|"扩容"| NPCH
    CA2 -->|"扩容"| NPGEN
```

**设计解读**：

1. **专用节点池 + 污点**：ClickHouse 是有状态、对 CPU/内存/磁盘延迟敏感的组件；用 `NO_SCHEDULE` 污点把通用负载挡在池外，再让 ClickHouse Pod 通过 `nodeSelector` + `toleration`（见 [values.yaml](../../../charts/clickhouse/values.yaml) 顶层 `nodeSelector`/`tolerations`）落进来。注意 Chart 中 Keeper 与 Server 共用同一组 `nodeSelector`/`tolerations`（由同一全局 values 渲染），所以 Keeper 也在 clickhouse 池上。
2. **Spot 取舍**：Spot 节点可被 GCP 以 30 秒通知抢占，价格显著低于按需。通用池默认 Spot 适合无状态、可重调度的工作负载；ClickHouse 池显式 `spot = false` 保证有状态副本不被批量回收。生产建议 `general_spot = false`（tfvars 示例注释也如此提示），因为通用池可能承载监控/入口组件。
3. **`SURGE` + `max_surge=1` + `max_unavailable=0`**：节点升级（或修复）时**先创建 1 个新节点，等就绪后再排空并删除旧节点**，任何时刻都不会减少可用节点数。对 ClickHouse 池而言，这配合 PDB（生产 `minAvailable: 2`）和 StatefulSet 多副本，保证滚动升级期间副本在线。代价是升级期间集群需要额外的 1 个节点配额，因此 `clickhouse_max_nodes` 应预留至少 +1 的空间。
4. **`auto_upgrade=true` + 维护窗口**：节点自动升级只在 `maintenance_policy.daily_maintenance_window.start_time = "18:00"`（UTC，即北京时间次日 02:00）执行；控制面升级由 `release_channel`（默认 `REGULAR`）节奏驱动，同样受维护窗口约束。`auto_repair=true` 会在节点 NotReady 时自动修复/重建。
5. **`workload_metadata_config { mode = "GKE_METADATA" }`**：这是 Workload Identity 的**必要前提**（见第 5 章）；同时 `oauth_scopes = ["https://www.googleapis.com/auth/cloud-platform"]` 给节点 SA 完整 scope，真正的权限边界由 IAM 角色（`lakehouse-nodes` 只有 5 个只读/写入角色）决定。
6. **CO container-optimized OS + Containerd**：COS 是精简不可变宿主，配合 Shielded VM（Secure Boot + Integrity Monitoring）显著减少宿主编排面；Containerd 是 GKE 默认运行时。

### 3.6 升级、维护窗口、发布通道

| 机制 | 仓库配置 | 说明 |
| --- | --- | --- |
| 发布通道 | `kubernetes_release_channel = "REGULAR"` | 控制面自动升级节奏；`RAPID` 更快拿特性、`STABLE` 更保守 |
| 每日维护窗口 | `maintenance_window_start = "18:00"` UTC | 节点自动升级只在该 4 小时窗口内滚动；控制面升级也受约束 |
| 节点自动升级 | `management { auto_upgrade = true }` | 节点与节点池跟随通道升级 |
| 节点自动修复 | `management { auto_repair = true }` | NotReady 节点自动重建 |
| 升级策略 | `SURGE` / `1` / `0` | 先增后减，不降容量 |
| 节点排空 | GKE 自动 `cordon + drain` | 配合 PDB 限制驱逐速率；ClickHouse 生产应配 `terminationGracePeriodSeconds`（Chart 已设 180s） |

**升级策略对比**：

| 策略 | 机制 | 优缺点 | 适用 |
| --- | --- | --- | --- |
| Surge（现状） | 先加新节点，再逐台排空旧节点 | 容量不降；需额外节点配额（`max_surge=1`） | 绝大多数场景 |
| `max_unavailable=1` | 先排空一台再加 | 更省配额，升级更快；期间容量下降 | 预算紧张、可容忍短暂容量下降 |
| 蓝绿节点池（手动） | 新建节点池 → 迁移工作负载 → 删旧池 | 完全可控、可快速回退；需人工/自动化编排 | ClickHouse 大版本、内核/运行时变更 |
| 控制面自动升级 + 可选维护排除 | `maintenance_policy` 还支持 `maintenance_exclusion` | 本仓库未配置排除；发布季可临时排除窗口 | 关键业务日 |

**生产建议**：不要依赖"改完集群字段就立刻升级"——升级由通道节奏触发；提前在 dev 环境观察同一通道的升级对 ClickHouse 滚动的影响，并在监控中确认 `system.replicas.is_readonly` 未因重启长期为 1。

### 3.7 Shielded nodes、Binary Authorization 与 OCI 镜像说明

- `enable_shielded_nodes = true` 在集群层启用 Shielded VM（并在节点池显式配置 Secure Boot + Integrity Monitoring）：Secure Boot 防止引导链被篡改，Integrity Monitoring 记录度量值。vTPM 由 GKE 托管。
- **Binary Authorization**：仓库通过 `dynamic "binary_authorization"` 按 `enable_binary_authorization` 开关，模式为 `PROJECT_SINGLETON_POLICY_ENFORCE`（使用项目级策略，强制校验）。启用前需要：配置 Attestor 与证明（或使用内置的"仅允许特定镜像仓库"简易策略）→ 将镜像同步到 Artifact Registry 并签名/生成证明 → 在项目中配置 Binary Authorization 策略 → 设 `enable_binary_authorization = true` 并 apply。未配置策略时直接开启会导致所有 Pod 创建被拒绝（包括系统组件可能受影响），因此默认 `false` 是安全的。
- 注意 Binary Authorization 只校验**集群中创建 Pod 时**的镜像；它不替代 Artifact Analysis 的漏洞扫描，两者互补（见第 8 章）。

### 3.8 第 3 章自检

1. 为什么 `general` 节点池 Pod 不会被调度到 `clickhouse` 节点池？（答：clickhouse 节点池有 `NoSchedule` 污点，普通 Pod 没有对应 toleration。）
2. 镜像从 Docker Hub 拉取走哪条网络路径？迁移到 Artifact Registry 后呢？（答：Docker Hub 走 Cloud NAT 出公网；Artifact Registry 走 Private Google Access 的 Google API 路由。）
3. `enable_private_endpoint = false` 时控制面是否暴露在公网？（答：有公网端点，但只接受 `master_authorized_cidrs` 白名单来源；默认 `0.0.0.0/0` 必须在生产收紧。）
4. `max_surge=1, max_unavailable=0` 对 ClickHouse 节点池升级意味什么？（答：升级期间至少多 1 个节点的配额，旧节点逐台排空；容量不降。）

---

## 第 4 章 Kubernetes 工作负载生产化与 Helm Chart 深潜

### 4.1 工作负载对象选型

| 需求 | 对象 | 本仓库选择 |
| --- | --- | --- |
| 无状态、可任意替换 | Deployment | 未使用（本仓库只有 ClickHouse） |
| 稳定网络标识、独立存储、有序身份 | StatefulSet + headless Service + `volumeClaimTemplates` | `clickhouse-server`、`clickhouse-keeper` |
| 稳定集群内 DNS | headless Service（`clusterIP: None`） | `clickhouse-server-headless`、`clickhouse-keeper-headless` |
| VPC 内暴露 | Service `type: LoadBalancer` + Internal 注解 | `svc/clickhouse`（8123/9000） |
| 单次运行 | Job / CronJob | 未使用（批处理交给 Dataproc） |
| 守护进程 | DaemonSet | 未使用 |

### 4.2 稳定 DNS：headless Service 与 `publishNotReadyAddresses`

ClickHouse 的集群拓扑在启动时必须通过主机名互相发现，且 Keeper 使用 Raft，节点需要在"未就绪"阶段就能解析到彼此。`server.yaml` 与 `keeper.yaml` 中的 headless Service 关键字段：

```yaml
apiVersion: v1
kind: Service
metadata:
  name: clickhouse-server-headless
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  ports:
    - { name: http, port: 8123, targetPort: 8123 }
    - { name: native, port: 9000, targetPort: 9000 }
  selector:
    app.kubernetes.io/name: clickhouse
    app.kubernetes.io/instance: clickhouse
    app.kubernetes.io/component: server
```

- headless Service 为每个选中的 Pod 创建形如 `<pod>.<svc>.<ns>.svc.cluster.local` 的 A 记录。
- `publishNotReadyAddresses: true`：Pod 未通过 readiness 探针时也发布 DNS 记录。**为什么必须**：Keeper 用 Raft 组网，后启动的节点需要解析到先启动但尚未 Ready 的邻居；ClickHouse 复制元数据里写死了所有副本主机名，若未 Ready 的 Pod 没有 DNS，会陷入互相等待。
- 主机名在 `configmap-server.yaml` 中按 ordinal 生成：`clickhouse-server-<ordinal>.clickhouse-server-headless.<namespace>.svc.cluster.local`，与 StatefulSet 的 `serviceName: clickhouse-server-headless` 对应。

### 4.3 对外暴露：Internal LoadBalancer Service

```yaml
metadata:
  name: clickhouse
  annotations:
    networking.gke.io/load-balancer-type: Internal
spec:
  type: LoadBalancer
  # 生产 overlay 才设置：
  # loadBalancerSourceRanges: ["10.0.0.0/8"]
  ports:
    - { name: http,   port: 8123, targetPort: 8123 }
    - { name: native, port: 9000, targetPort: 9000 }
```

- GKE 看到 `networking.gke.io/load-balancer-type: Internal` 注解后，会创建**内部 TCP 负载均衡器**：分配一个来自 VPC 的私有 IP，只对同 VPC/已连接网络可达，不做公网发布。
- **为什么需要 ILB**：Dataflow worker 是独立的 GCE VM（Dataflow 托管资源，但运行在你的 VPC 子网），不是 GKE Pod，无法访问 ClusterIP；ClickHouse 的 8123 HTTP 端口需要被 worker 直接访问。`Makefile` 用 `kubectl -n lakehouse get svc clickhouse -o jsonpath='{.status.loadBalancer.ingress[0].ip}'` 取到该 IP 作为 `--clickhouse_host`。
- `loadBalancerSourceRanges: ["10.0.0.0/8"]`（prod overlay）在 LB 层再加一层来源限制；dev 为空表示同 VPC 内任意来源可达（仍受 NetworkPolicy 约束）。
- **成本**：ILB 有按小时计的转发规则费用，若只需集群内访问，把 `server.service.type` 改为 `ClusterIP` 可省去（`values.yaml` 注释亦提示）。

### 4.4 探针三件套：readiness / liveness / startup

仓库中 server 与 keeper 都配置了 readiness 与 liveness（未使用 `startupProbe`，因为 ClickHouse 首次启动虽慢但由 `initialDelaySeconds` 覆盖）：

| 容器 | readiness | liveness | 说明 |
| --- | --- | --- | --- |
| clickhouse | `exec` 执行 `clickhouse-client --user lakehouse --password "$CH_WRITER_PASSWORD" --query "SELECT 1"`；`initialDelaySeconds=15`、`periodSeconds=10`、`timeoutSeconds=5` | 同一命令；`initialDelaySeconds=60`、`periodSeconds=20`、`timeoutSeconds=5`、`failureThreshold=6` | 探针验证的是"能认证并执行查询"，不仅是端口通；密码不对也会失败 |
| keeper | `tcpSocket: 9181`；`initialDelaySeconds=10`、`periodSeconds=10` | `tcpSocket: 9181`；`initialDelaySeconds=30`、`periodSeconds=20`、`failureThreshold=6` | Keeper 无认证，TCP 端口可连即可 |

**最佳实践对照**：

- `startupProbe`（本仓库未用）：若应用冷启动可能超过 `liveness` 的 `initialDelaySeconds + failureThreshold × periodSeconds`（当前约 60+6×20=180s），应加 `startupProbe` 防止启动期被误杀；ClickHouse 在生产大规模数据下恢复可能超过 180s，**建议演进**：为 server 容器增加 `startupProbe`（同样 exec `SELECT 1`，`failureThreshold=30`、`periodSeconds=10`），或把 `livenessProbe.initialDelaySeconds` 调大。
- 探针命令中使用环境变量 `$CH_WRITER_PASSWORD`（`bash -c` 展开），而非把密码写进命令行参数——避免 `kubectl describe pod` 泄露明文密码。这是一个容易被忽略的安全细节。
- readiness 失败 → Pod 从 Service Endpoints 摘除（但 headless 仍发布 DNS），不会接收 ILB 流量；liveness 失败 → kubelet 重启容器。
- Keeper 的 `terminationGracePeriodSeconds=60`、Server 为 `180`：StatefulSet 删除 Pod 时先 SIGTERM，ClickHouse 需要在宽限期内 flush 并关闭与 Keeper 的会话，否则会留下只读副本等待元数据修复。

### 4.5 资源 requests/limits 与调度算术

`values.yaml`（dev）与 `values-prod.yaml`（prod）对比：

| 组件 | 环境 | requests | limits | 存储 |
| --- | --- | --- | --- | --- |
| keeper | dev（×1） | 200m / 512Mi | 1 / 1Gi | 10Gi `premium-rwo` |
| keeper | prod（×3） | 500m / 1Gi | 2 / 2Gi | 20Gi |
| server | dev（×1） | 1 / 4Gi | 3 / 12Gi | 100Gi |
| server | prod（×4，2 shard × 2 replica） | 2 / 8Gi | 6 / 24Gi | 500Gi |

**调度算术（生产 overlay）**：`n2-standard-4` 为 4 vCPU / 16 GiB。GKE 会预留一部分资源给系统，实际 allocatable CPU 略低于 4 核（约 3.9 核以内）。每个 server Pod requests 2 vCPU / 8 GiB：

- 单节点可放 **1 个** server Pod（2 个需要 4 vCPU，通常超过 allocatable）；因此 4 个 server Pod 需要 **4 个 clickhouse 节点**，再加 3 个 Keeper Pod（每个 0.5 vCPU/1Gi，可多个共享节点，但受 `topologySpreadConstraints` 尽量打散到不同节点）。README 给出的 `clickhouse_min_nodes = 2` 是**起步最低值**，精确核算时建议 `clickhouse_min_nodes ≥ 4`、`clickhouse_max_nodes ≥ 6`（为 `max_surge=1` 预留 1 个升级槽位）或改用 `n2-standard-8`（tfvars 示例中有注释）。
- `topologySpreadConstraints` 使用 `maxSkew: 1`、`topologyKey: kubernetes.io/hostname`、`whenUnsatisfiable: ScheduleAnyway`：**只是"尽量打散"，不会阻止调度**；若想强约束（例如 Keeper 每个节点最多 1 个）可改为 `DoNotSchedule`，但需要节点数足够，否则 Pod 会 Pending。
- Keeper 的 PVC 为 20Gi（prod），Server 为 500Gi；`premium-rwo` 对应 `pd.csi.storage.gke.io` 的 SSD 持久盘，支持在线扩容（`gcloud` / 修改 PVC，或更新 `server.storage` 后重新 apply——注意 StatefulSet `volumeClaimTemplates` 不可原地修改，改 storage 需要手动 `kubectl patch pvc` 或重建 StatefulSet，这是 StatefulSet 的常见陷阱）。
- `max_server_memory_usage_to_ram_ratio = 0.8`（`configmap-server.yaml`）让 ClickHouse 使用不超过容器内存的 80%；若 container limit 是 12Gi，ClickHouse 自限约 9.6Gi，留出页缓存与开销，避免 OOMKill。调整 limits 时同步评估。

### 4.6 PodDisruptionBudget 与拓扑分布

```yaml
# charts/clickhouse/templates/pdb.yaml（仅 prod overlay 启用）
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: clickhouse-server
spec:
  minAvailable: 2
  selector:
    matchLabels:
      app.kubernetes.io/name: clickhouse
      app.kubernetes.io/instance: clickhouse
      app.kubernetes.io/component: server
```

- PDB 只约束**自愿中断**（节点 drain、集群升级、`kubectl drain`），不约束崩溃/驱逐/OOM。
- prod 有 4 个 server Pod，`minAvailable: 2` 允许同时驱逐最多 2 个——恰好是"每个 shard 至少保留 1 个副本"的最小安全线（`values-prod.yaml` 注释）。如果节点数是 2 且每个节点 2 个 Pod，则 drain 一个节点会同时驱逐 2 个 Pod，PDB 允许但短暂降容；扩容到 4 节点后 drain 一次只影响 1 个。
- Keeper 没有 PDB：3 副本 Raft 容忍 1 个失效；若节点 drain 同时驱逐 2 个 Keeper 会失去多数派导致 ClickHouse 只读。**风险提示**：节点数不少于 Keeper 副本数且 `topologySpread` 有效时，一次 drain 只驱逐 1 个 Keeper；否则建议为 Keeper 也加 PDB（`minAvailable: 2`）——这是仓库可以增强的点。
- 注意 PDB 与 `max_unavailable=0, max_surge=1` 的组合：集群升级时一台一台排空，PDB 允许（不会卡住升级）。

### 4.7 securityContext 容器加固逐项

**Pod 级**（server 与 keeper 相同）：

```yaml
securityContext:
  runAsNonRoot: true
  runAsUser: 101
  runAsGroup: 101
  fsGroup: 101
  seccompProfile:
    type: RuntimeDefault
```

**容器级**（server 与 keeper 相同）：

```yaml
securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities:
    drop: ["ALL"]
```

| 字段 | 作用 | 为什么本仓库这样配 |
| --- | --- | --- |
| `runAsNonRoot` + uid/gid 101 | 强制非 root 运行（ClickHouse 官方镜像内 `clickhouse` 用户即 101） | 防止容器逃逸后获得节点 root |
| `fsGroup: 101` | 让挂载的 PVC 属组为 101，Pod 可写数据目录 | 配合只读根文件系统，只有卷可写 |
| `seccompProfile: RuntimeDefault` | 启用容器运行时默认 seccomp 白名单 | 缩小系统调用面 |
| `allowPrivilegeEscalation: false` | 禁止 setuid 提权 | 阻断二进制提权链 |
| `readOnlyRootFilesystem: true` | 根文件系统只读 | 镜像不可被写入；写点全部显式挂载 |
| `capabilities.drop: ["ALL"]` | 丢弃全部 Linux capabilities | 最小权限（ClickHouse 不需要任何特权能力） |
| 可写挂载 | `data`（PVC）、`logs`/`run`/`tmp`（emptyDir） | 只读根下唯一可写位置 |
| `config` 挂载 | `subPath` 只读挂载 ConfigMap 的三个 XML | 配置不进镜像，可审计可版本化 |

**镜像默认用户锁定**（`configmap-server.yaml` 的 `users-default.xml`）：

```xml
<users>
  <default>
    <password replace="replace"></password>
    <networks replace="replace">
      <ip>127.0.0.1</ip>
      <ip>::1</ip>
    </networks>
  </default>
</users>
```

镜像自带的 `default` 用户可能无密码且允许任意来源；`replace="replace"` 强制覆盖镜像内置配置，将网络限制到本机回环。这样即使有人误连，也只能从容器本机以 `default` 访问，跨 Pod 访问必须使用 `lakehouse`（写入）或 `reader`（只读）账号。

**账号隔离**（`users-lakehouse.xml`）：`lakehouse` 用 `default` profile（可写、可 DDL 初始化），`reader` 用自定义 `readonly` profile（`readonly=1`）；两者密码都通过 `from_env` 从 Secret 注入的环境变量读取，**ConfigMap 与 values 中没有明文密码**（`values.yaml` 的 `auth.existingSecret: clickhouse-credentials`）。

### 4.8 `automountServiceAccountToken` 与 `terminationGracePeriodSeconds`

- Keeper 的 Pod spec 显式设置 `automountServiceAccountToken: false`：Keeper 不访问任何 Kubernetes API 或 GCP API，因此不挂载 SA token。注意区分两件事：该字段控制的是 **Kubernetes API 的 token 卷**；而 Workload Identity 走的是节点的 **GKE Metadata Server**，依赖的是 Pod 的 `serviceAccountName` 与 KSA 注解，与这个 token 卷无关。Server 在 Chart 中未显式关闭（沿用默认 `true`），保留了它对 K8s API 的只读访问能力；高合规场景若确认没有组件调用 K8s API，也可以把 server 的 `automountServiceAccountToken` 设为 `false`（需实测验证 Workload Identity 不受影响）。
- `terminationGracePeriodSeconds`：Server 180s、Keeper 60s。Kubernetes 发送 SIGTERM 后等待进程退出，超时则 SIGKILL。ClickHouse 在 180s 内完成合并任务收尾与 Keeper 会话注销；对生产 500Gi 卷，过短的宽限期可能导致副本被标记为只读/需要修复。

### 4.9 StatefulSet 滚动更新机制

- StatefulSet 默认按**逆序**（ordinal 从大到小）逐个更新 Pod，并且等前一个 Ready 后才处理下一个。
- 本 Chart 设置 `podManagementPolicy: Parallel`：该字段只影响**创建/删除**时的顺序（并行创建，加快首次启动与 Keeper 组网），**不影响** RollingUpdate 的更新顺序（仍按 ordinal 逆序、逐个）。
- `updateStrategy` 未显式设置 → 默认 `RollingUpdate`（partition 0）。
- `serviceName: <fullname>-server-headless` 让每个 Pod 获得稳定 DNS，PVC 由 `volumeClaimTemplates` 按 `<模板名>-<sts名>-<ordinal>` 命名（`data-clickhouse-server-0`）。
- 触发重建的方式（可预期）：
  1. `helm upgrade` 改变 Pod 模板（镜像、env、资源、探针等）；
  2. ConfigMap 内容变化 → `checksum/config` 注解值变化（模板里 `include (print $.Template.BasePath "/configmap-server.yaml") . | sha256sum`）→ Pod 模板 hash 变化 → 自动滚动；
  3. `kubectl rollout restart statefulset/clickhouse-server`（密码轮换时用，见第 5 章）。
- `helm upgrade --wait --timeout 15m`（`Makefile`）会等待 StatefulSet 达到 `Ready` 状态（所有副本 updated & ready）；15 分钟对 4 个 500Gi 卷的生产环境可能偏紧，调大 `--timeout` 是常见操作。

### 4.10 Helm Chart 结构与渲染管线

```
charts/clickhouse/
├── Chart.yaml              # apiVersion v2, name clickhouse, version 0.1.0, appVersion "26.3"
├── values.yaml             # dev 默认值
├── values-prod.yaml        # 生产 overlay（2 shard × 2 replica、Keeper 3、PDB、PodMonitoring）
└── templates/
    ├── _helpers.tpl            # fullname / selectorLabels / labels / keeperImage / serverImage / serviceAccountName
    ├── configmap-keeper.yaml   # 每个 Keeper 一份 XML（server_id、raft 拓扑）
    ├── configmap-server.yaml   # config.xml + users-lakehouse.xml + users-default.xml
    ├── serviceaccount.yaml     # KSA + Workload Identity 注解
    ├── keeper.yaml             # headless Service + StatefulSet
    ├── server.yaml             # headless Service + ILB Service + StatefulSet
    ├── networkpolicy.yaml      # server + keeper 入站策略
    ├── pdb.yaml                # 仅 server，prod 才启用
    ├── podmonitoring.yaml      # GMP PodMonitoring，prod 才启用
    └── NOTES.txt               # 安装后提示（中文）
```

```mermaid
flowchart LR
    V["values.yaml<br/>（默认值）"] --> MERGE["helm 值合并<br/>右覆盖左"]
    VP["-f values-prod.yaml<br/>（overlay）"] --> MERGE
    SET["--set serviceAccount.gcpServiceAccount=..."] --> MERGE
    MERGE --> TPL["模板渲染<br/>_helpers.tpl + range/dynamic"]
    TPL --> CM["ConfigMap x2"]
    TPL --> STS["StatefulSet x2"]
    TPL --> SVC["Service x4"]
    TPL --> SEC["ServiceAccount"]
    TPL --> NP["NetworkPolicy x2"]
    TPL --> PDB["PodDisruptionBudget（条件）"]
    TPL --> PM["PodMonitoring（条件）"]
    CM --> HASH["checksum/config 注解<br/>sha256sum(ConfigMap 渲染结果)"]
    HASH --> STS
    STS --> API["Kubernetes API<br/>helm upgrade --install --wait"]
    API --> HELMREV["Helm release revision<br/>记录 manifest + values，可 rollback"]
```

- **值的合并规则**：`values.yaml` 为基础，`-f` 文件按顺序深度合并，`--set` 优先级最高。`values-prod.yaml` 只写差异（例如不重复 `service.type`），这种 overlay 模式避免复制整份配置。
- **`_helpers.tpl`**：`clickhouse.fullname`（若 release 名包含 chart 名则用 release 名，否则 `<release>-<chart>`）；`selectorLabels` 与 `labels` 区分"稳定选择器"与"含版本信息的元数据标签"（`helm.sh/chart`、`managed-by` 不应进 selector）；`serverImage`/`keeperImage` 在有 digest 时输出 `repo:tag@digest`（tag + digest 双锁定），否则 `repo:tag`。
- **`checksum/config`**：把渲染后的 ConfigMap 做 sha256 放进 Pod 模板注解，实现"配置变更即触发滚动重启"。这是 Helm 的经典模式；注意它只对渲染时读取的模板生效，如果用 `lookup` 读集群内容则不适用。
- **条件渲染**：`{{- if .Values.networkPolicy.enabled }}`、`{{- if .Values.server.podDisruptionBudget.enabled }}`、`{{- if and .Values.server.metrics.enabled .Values.server.metrics.podMonitoring.enabled }}`、`{{- if .Values.serviceAccount.create }}`、Service 注解块 `{{- if or (and (eq type "LoadBalancer") .internal) .annotations }}`。
- **NOTES.txt**：安装后打印三件事——查看 Pod、`make ddl`、用只读账号查询的示例。它是"运维即文档"的一部分，但**不会被 git 监视**，修改时注意与 `docs/operations.md` 保持一致。
- **`helm lint` / `helm template` / `helm rollback`**：

```bash
helm lint charts/clickhouse
helm lint charts/clickhouse -f charts/clickhouse/values-prod.yaml
helm template clickhouse charts/clickhouse -f charts/clickhouse/values-prod.yaml | grep -E "^kind:|^  name:"
helm history clickhouse -n lakehouse
helm rollback clickhouse -n lakehouse          # 回滚到上一个 revision
helm get manifest clickhouse -n lakehouse | sed -n '1,80p'
```

### 4.11 ClickHouse Chart 逐文件走读

**`server.yaml`（核心）**：

- `replicas: {{ $serverReplicas := mul shards replicas }}` → prod `2 × 2 = 4`。
- 启动命令（容器内）：

```bash
ORDINAL="${HOSTNAME##*-}"
export CH_SHARD="$((ORDINAL / ${CH_REPLICAS:-1}))"
export CH_REPLICA="$((ORDINAL % ${CH_REPLICAS:-1}))"
exec /entrypoint.sh clickhouse-server
```

配合 `macros`：

```xml
<macros>
  <shard from_env="CH_SHARD"/>
  <replica from_env="CH_REPLICA"/>
  <cluster>lakehouse</cluster>
</macros>
```

**ordinal → (shard, replica) 映射**（`shards=2, replicas=2`）：

```mermaid
flowchart LR
    O0["clickhouse-server-0<br/>ordinal 0 → shard 0 / replica 0"] --> S0["shard 0"]
    O1["clickhouse-server-1<br/>ordinal 1 → shard 0 / replica 1"] --> S0
    O2["clickhouse-server-2<br/>ordinal 2 → shard 1 / replica 0"] --> S1["shard 1"]
    O3["clickhouse-server-3<br/>ordinal 3 → shard 1 / replica 1"] --> S1
    S0 -->|"ReplicatedReplacingMergeTree<br/>Keeper 协调"| KQ["Keeper 多数派<br/>至少 2/3 在线"]
    S1 --> KQ
    KQ --> K1["clickhouse-keeper-0"]
    KQ --> K2["clickhouse-keeper-1"]
    KQ --> K3["clickhouse-keeper-2"]
```

- `config.xml` 中 `remote_servers.<clusterName>` 按 `until $shards` / `until $replicas` 生成 `<shard><internal_replication>true</internal_replication><replica><host>...</host></replica></shard>`；`<zookeeper>` 列出所有 Keeper（9181）。`internal_replication=true` 表示写入只进一个副本，由 ReplicatedMergeTree 自行同步，避免写放大。
- `zookeeper` 段让 ClickHouse 的 `Replicated*` 引擎与 `ON CLUSTER` 分布式 DDL 通过 Keeper 协调；`distributed_ddl.path = /clickhouse/task_queue/ddl` 是 DDL 队列路径。
- `prometheus` 段在 `server.metrics.enabled` 时暴露 9363 `/metrics`（`metrics`、`asynchronous_metrics`、`events`、`errors`、`histograms` 全开，指标名带 `ClickHouseProfileEvents_`、`ClickHouseAsyncMetrics_` 等前缀，与 `docs/operations.md` §2 对应）。
- env：`CH_WRITER_PASSWORD` ← `clickhouse-credentials` 的 `password`；`CH_READER_PASSWORD` ← `reader_password`；`CH_REPLICAS` 用于计算 replica 序号。

**`keeper.yaml`**：

- `replicas: {{ .Values.keeper.replicas }}`（dev 1，prod 3）；`serviceName` 指向 `clickhouse-keeper-headless`（9181 client、9234 raft）。
- 每个 Pod 的配置从同一 ConfigMap 中以 `subPathExpr: $(POD_NAME)` 选取自己的 key（`configmap-keeper.yaml` 用 `range $i := until $replicas` 生成 `clickhouse-keeper-<i>` 键）：`server_id = i+1`，raft_configuration 列出所有 Keeper 的 `hostname:9234`；`tcp_port: 9181`；协调参数 `operation_timeout_ms=10000`、`session_timeout_ms=30000`。
- 数据路径 `/var/lib/clickhouse/coordination/{log,snapshots}` 位于 PVC `data`。
- `podManagementPolicy: Parallel` 让 3 个 Keeper 同时启动形成仲裁，避免默认 OrderedReady 下第一个 Pod 等待超过 session timeout 的慢启动问题。

**`serviceaccount.yaml`**：

```yaml
{{- if .Values.serviceAccount.create }}
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ include "clickhouse.serviceAccountName" . }}
  {{- if .Values.serviceAccount.gcpServiceAccount }}
  annotations:
    iam.gke.io/gcp-service-account: {{ .Values.serviceAccount.gcpServiceAccount }}
  {{- end }}
{{- end }}
```

KSA 名默认 `clickhouse`，与 [iam.tf](../../../infra/iam.tf) 中 Workload Identity 绑定成员 `serviceAccount:<project>.svc.id.goog[lakehouse/clickhouse]` 一一对应；`gcpServiceAccount` 由 Makefile 在 `helm upgrade` 时 `--set` 注入（`lakehouse-clickhouse@<project>.iam.gserviceaccount.com`）。

**`podmonitoring.yaml`（prod）**：

```yaml
apiVersion: monitoring.googleapis.com/v1
kind: PodMonitoring
spec:
  selector:
    matchLabels: { app.kubernetes.io/name: clickhouse, app.kubernetes.io/instance: clickhouse, app.kubernetes.io/component: server }
  endpoints:
    - port: 9363
      interval: 30s
      path: /metrics
      timeout: 10s
```

需要集群 `monitoring_config { managed_prometheus { enabled = true } }`（`gke.tf` 已开启）以及 GKE Managed Collection（GMP）的 CRD `PodMonitoring`。

**`networkpolicy.yaml` / `pdb.yaml`**：已在 3.4 与 4.6 解读，此处不赘述。

### 4.12 滚动更新、PDB 与探针的状态配合

```mermaid
stateDiagram-v2
    [*] --> Pending: StatefulSet 创建 Pod
    Pending --> Starting: 调度到 clickhouse 节点池
    Starting --> NotReady: 容器启动（initialDelay 内探针不计失败）
    NotReady --> Ready: readinessProbe 成功（SELECT 1）
    Ready --> NotReady: readiness 连续失败 / ConfigMap 变更触发重建
    NotReady --> Starting: livenessProbe 连续失败（failureThreshold=6）→ 重启容器
    Ready --> Terminating: helm upgrade / rollout restart / node drain
    Terminating --> [*]: SIGTERM → 180s 内优雅退出 → PVC 保留
    state "PDB minAvailable=2（prod，4 副本）" as PDB
    Ready --> PDB: 节点驱逐请求受 PDB 约束
```

- 对单副本 dev：任何重建都会短暂不可用，`helm upgrade --wait` 会等待其恢复；`kubectl -n lakehouse rollout status statefulset/clickhouse-server` 观察进度。
- 对 4 副本 prod：逆序更新，每次只更新一个 ordinal；Keeper 3 副本始终有多数派；`helm rollback` 会把 Pod 模板恢复为旧 revision 并再次逆序滚动。

### 4.13 Helm 实践清单

1. **值文件分层**：`values.yaml` 只放 dev 安全默认，`values-prod.yaml` 只放差异；不要用 `--set` 传业务大量配置（只在 Makefile 里传一个 SA 注解，合理）。
2. **固定 chart 版本**：`Chart.yaml` 的 `version: 0.1.0` 在每次修改模板后应递增（SemVer），便于 `helm history` 审计；`appVersion: "26.3"` 与镜像 tag 对齐。
3. **渲染成功不代表集群接受**：`helm template` 只验证 YAML 与模板；CRD（`PodMonitoring`）、RBAC、webhook（Binary Authorization）问题要到 `--dry-run=server` 或 `--wait` 才暴露。
4. **回滚边界**：Helm rollback 只回滚已管理的资源；PVC（StatefulSet `volumeClaimTemplates`）不会被删除或回滚——这是有意的数据保护，但也意味着数据 schema 变更不能靠 rollback 撤销。
5. **配置变更触发滚动**：本 Chart 只对 ConfigMap 做了 `checksum/config`；若未来增加 Secret 模板，也需要同样处理，或使用 `kubectl rollout restart`。
6. **`NOTES.txt` 是运维入口**：保持其中命令与实际环境变量一致（如 `lakehouse-<env>-clickhouse-reader-password`）。

### 4.14 第 4 章自检

1. 为什么 headless Service 需要 `publishNotReadyAddresses: true`？（答：Keeper/ClickHouse 组网需要解析尚未 Ready 的邻居主机名。）
2. `checksum/config` 注解为什么能触发滚动重启？（答：ConfigMap 渲染结果变化 → 注解哈希变化 → Pod 模板变化 → StatefulSet 按策略滚动。）
3. 生产 4 个 server Pod、2 shard × 2 replica，`minAvailable: 2` 是否安全？（答：安全线是每 shard 至少 1 副本；允许同时驱逐 2 个时需保证驱逐的是不同 shard/不同节点，实际由节点 drain 一次 1 节点 + topology spread 控制。）
4. `readOnlyRootFilesystem: true` 后 ClickHouse 还能写什么？（答：只有挂载的 `data` PVC、`logs`/`run`/`tmp` emptyDir。）

---

## 第 5 章 IAM、Workload Identity 与 Secret Manager

### 5.1 GCP IAM 模型速览

- **成员（member）**：`user:`、`group:`、`serviceAccount:`、`domain:`、特殊组（如 `allUsers`）。
- **角色（role）**：权限集合。**基本角色**（`roles/owner`、`roles/editor`、`roles/viewer`）粒度过粗，仓库明确"不授予 owner/editor"（[docs/security.md](../../security.md) §5）；**预定义角色**（如 `roles/dataflow.worker`）是最小权限的默认选择；**自定义角色**用于预定义角色仍过宽时。
- **绑定（binding）**：`member + role + resource`。资源层级树：组织 → 文件夹 → 项目 → 具体资源（GCS 桶、Secret、服务账号）。权限沿层级继承，**越往下越窄**。
- **Terraform 资源语义**（关键区别）：

| 资源 | 语义 | 何时用 |
| --- | --- | --- |
| `google_project_iam_member` / `google_storage_bucket_iam_member` / `google_secret_manager_secret_iam_member` / `google_service_account_iam_member` | **增量**：只保证该成员有该角色，不动其他成员 | 推荐，本仓库全部使用 |
| `google_project_iam_binding` | **权威**：接管该角色的全部成员，会删除未列出的成员 | 仅当你是该角色唯一管理者时；共享角色禁用 |
| `google_project_iam_policy` | 全量策略接管（最危险） | 几乎不用 |

### 5.2 六个服务账号矩阵与最小权限复核

[gke.tf](../../../infra/gke.tf) 节点池的 `node_config.service_account`、[orchestration.tf](../../../infra/orchestration.tf) 的 workflow/runtime SA、[Makefile](../../../Makefile) 的 Dataflow `--service_account_email` 与 `--set serviceAccount.gcpServiceAccount` 共同引用这 6 个 SA（[iam.tf](../../../infra/iam.tf)）：

| 服务账号（`account_id`） | 使用方 | 授予角色（资源层级） | 复核意见 |
| --- | --- | --- | --- |
| `lakehouse-nodes` | GKE 节点（两个节点池） | 项目级：`logging.logWriter`、`monitoring.metricWriter`、`monitoring.viewer`、`stackdriver.resourceMetadata.writer`、`artifactregistry.reader` | 最小集。`monitoring.viewer` 略宽（节点通常只需写指标），可评估删除；`artifactregistry.reader` 是拉私有镜像所需 |
| `lakehouse-streaming` | Dataflow worker | 项目级：`dataflow.worker`、`pubsub.subscriber`、`pubsub.viewer`；桶级：lake 桶 `storage.objectAdmin`；Secret 级：仅写入账号 Secret 的 `secretmanager.secretAccessor` | 合理。注意 `storage.objectAdmin` 是桶级，不含桶元数据/IAM；Secret 只授写入账号，**读不到 reader 密码** |
| `lakehouse-batch` | Dataproc Serverless 作业 | 项目级：`dataproc.worker`、`biglake.editor`；桶级：lake 桶 `storage.objectAdmin` | 合理。`biglake.editor` 提供 REST Catalog 读写与 vended credentials 能力 |
| `lakehouse-orchestrator` | Cloud Workflows 执行身份 | 项目级：`dataproc.editor`；桶级：lake 桶 `storage.objectViewer`；SA 级：对 `lakehouse-batch` 的 `iam.serviceAccountUser` | 合理。`objectViewer` 是为了创建 batch 时校验 `mainPythonFileUri` 可读（代码注释）；`serviceAccountUser` 用于以 batch SA 运行作业 |
| `lakehouse-scheduler` | Cloud Scheduler 的 OAuth 调用身份 | 项目级：`workflows.invoker`；SA 级：对 `lakehouse-orchestrator` 的 `iam.serviceAccountUser` | 合理。Terraform 执行者自身还需要对 scheduler SA 的 `actAs`（Owner 已隐含） |
| `lakehouse-clickhouse` | ClickHouse Server Pod（Workload Identity） | 桶级：lake 桶 `storage.objectViewer`；SA 级：`roles/iam.workloadIdentityUser` 授予 `serviceAccount:<project>.svc.id.goog[lakehouse/clickhouse]` | 只读；若 ClickHouse 无需直接读 GCS 可进一步收窄（当前用于从 GCS 读取/回灌场景） |

**IAM 复核方法**（面试与实战都常考）：

```bash
# 列出项目级策略中与 lakehouse 相关的成员绑定
gcloud projects get-iam-policy "$PROJECT_ID" --format=json \
  | jq '.bindings[] | select(.members[]? | contains("lakehouse-")) | {role, members}'
# 查看 ClickHouse GSA 上的 Workload Identity 绑定
gcloud iam service-accounts get-iam-policy \
  "lakehouse-clickhouse@${PROJECT_ID}.iam.gserviceaccount.com"
# 查看某个 Secret 的访问者
gcloud secrets get-iam-policy lakehouse-dev-clickhouse-password --project "$PROJECT_ID"
```

复核要点：① 有没有 `owner/editor`；② 项目级 `storage.objectAdmin` 是否被误授（应只到桶级）；③ 是否有人类用户被授予服务账号的 `actAs`；④ Secret 是否存在 `allUsers` / 过宽绑定；⑤ SA 是否启用了密钥（仓库不创建任何 `google_service_account_key`，可用 `gcloud iam service-accounts keys list` 审计为 0）。

### 5.3 Workload Identity 流程

Workload Identity 让 KSA 以 GSA 身份调用 Google API，**无需下载 JSON 密钥**。仓库三要素：

1. 集群级：`workload_identity_config { workload_pool = "<project>.svc.id.goog" }`（[gke.tf](../../../infra/gke.tf)）。
2. 节点池级：`workload_metadata_config { mode = "GKE_METADATA" }`（两个节点池都有）。
3. 绑定：GSA 上的 `roles/iam.workloadIdentityUser` 成员 `serviceAccount:<project>.svc.id.goog[lakehouse/clickhouse]`；KSA 上的注解 `iam.gke.io/gcp-service-account: lakehouse-clickhouse@<project>.iam.gserviceaccount.com`（由 Makefile `--set serviceAccount.gcpServiceAccount=...` 注入）。

```mermaid
sequenceDiagram
    autonumber
    participant POD as ClickHouse Pod<br/>(KSA lakehouse/clickhouse)
    participant MDS as GKE Metadata Server<br/>(节点上 DaemonSet, 拦截 169.254.169.254)
    participant STS as GCP STS<br/>(securitytoken.googleapis.com)
    participant IAM as IAM Credentials API
    participant API as GCS / Google API

    POD->>MDS: GET metadata/.../identity?audience=...&format=full
    MDS->>MDS: 校验请求确实来自该 Pod 的 network namespace<br/>并读取 Pod 的 serviceAccountName
    MDS-->>POD: 返回签名的 KSA JWT（含 sub=system:serviceaccount:lakehouse:clickhouse）
    POD->>STS: token 交换（KSA JWT → GCP 访问令牌）
    STS->>IAM: 校验 workloadIdentityUser 绑定（<project>.svc.id.goog[lakehouse/clickhouse] → GSA）
    IAM-->>STS: 允许模拟 GSA
    STS-->>POD: 短期 access token（默认 1 小时）
    POD->>API: Authorization: Bearer <token>
    API-->>POD: 按 lakehouse-clickhouse 的 IAM 角色鉴权（如 storage.objectViewer）
```

**关键理解与排障**：

- 应用代码无需改动：Google 客户端库/`gcloud`/`curl` 走 metadata server `http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token`（带 `Metadata-Flavor: Google` 头），GKE metadata server 在节点上把 Pod 身份映射到 KSA → GSA。
- **作业负载身份不是节点 SA**：`GKE_METADATA` 模式下，Pod 默认拿不到节点 SA 的 token，只有配置了 GSA 注解的 KSA 才能换取 GSA 的 token；未注解的 KSA 访问 metadata 会返回 403 或仅得到无权限身份。
- 常见故障：注解写错 GSA 邮箱；Terraform 变量 `clickhouse_namespace` 与 Helm `--namespace` 不一致；`serviceAccount.create=false` 导致 KSA 不存在；手工改了 KSA 名（`iam.tf` 中 KSA 名 `clickhouse` 是字面量，不随变量变化）；集群未启用 WI（需要重建/更新集群，不是可在线切换的轻量操作）。
- 验证方法见第 12 章 Lab 6：在 Pod 内请求 metadata server 返回 `lakehouse-clickhouse@<project>.iam.gserviceaccount.com`。

### 5.4 编排链路中的 `actAs` 授权链

```mermaid
flowchart LR
    SCH["Cloud Scheduler Job<br/>lakehouse-env-daily-batch"] -->|"OAuth token = lakehouse-scheduler<br/>需要 workflows.invoker"| WF["Cloud Workflows 执行<br/>service_account = lakehouse-orchestrator"]
    SCH -.->|"SA 级 iam.serviceAccountUser<br/>on lakehouse-orchestrator"| WF
    WF -->|"dataproc.editor<br/>batches.create"| DP["Dataproc Batch<br/>environmentConfig.execution.serviceAccount = lakehouse-batch"]
    WF -.->|"SA 级 iam.serviceAccountUser<br/>on lakehouse-batch"| DP
    DP -->|"dataproc.worker + biglake.editor + 桶 objectAdmin"| GCS[("GCS 桶 + BigLake Catalog")]
    WF -->|"桶 objectViewer（校验 mainPythonFileUri）"| GCS
    DEP["Terraform 执行者（Owner/自定义）"] -.->|"actAs scheduler SA 才能创建 Scheduler Job"| SCH
```

- **`iam.serviceAccountUser`（actAs）** 的规则：一个身份要让某个资源以另一个 SA 身份运行，就必须对该 SA 有 `actAs`（或 `roles/iam.serviceAccountUser`/`roles/iam.serviceAccountTokenCreator` 等）。这条链上共有三次：Terraform 执行者 → scheduler SA；scheduler SA → orchestrator SA；orchestrator SA → batch SA。
- 最小权限实践：在组织级用 **IAM Conditions** 把 `actAs` 限定到特定资源或路径；在 Terraform 中优先使用 `google_service_account_iam_member`（SA 级）而非项目级授予，仓库正是这么做的。

### 5.5 Secret Manager 设计

[storage.tf](../../../infra/storage.tf) 中只创建**两个空的 Secret 容器**：

```hcl
resource "google_secret_manager_secret" "clickhouse_password" {
  project   = var.project_id
  secret_id = local.clickhouse_secret          # lakehouse-<env>-clickhouse-password
  replication { auto {} }                      # 自动多区域复制
  labels = var.labels
  depends_on = [google_project_service.apis]
}
# clickhouse_reader_password 同理
```

- **为什么密码不进 Terraform**：版本由 [bootstrap.sh](../../../scripts/bootstrap.sh) 用 Python `secrets.token_urlsafe(24)` 生成并经 `gcloud secrets versions add --data-file=-`（stdin）写入，避免进入 tfvars、state、shell history。
- **为什么 `replication { auto {} }`**：自动复制让 Google 在多个区域保存副本，单区域故障不影响密码可用性；代价是略高的存储/请求费用（几乎可忽略）。合规场景可改 `user_managed` 指定区域，或用 CMEK。
- **版本模型**：`versions add` 产生递增版本号；`versions access latest` 取最新启用版本；`versions disable/destroy` 禁用或销毁旧版本。**建议流程**：加新版本 → 验证 → 禁用旧版本 → 观察期后销毁。
- **访问控制**：只有 `lakehouse-streaming` 被授予**写入账号** Secret 的 `secretmanager.secretAccessor`；reader 密码不授予任何工作负载 SA，只有人类运维/BI 通过 `gcloud secrets versions access`（需要 `roles/secretmanager.secretAccessor` 或 `viewer`+`accessor`）读取。

### 5.6 `bootstrap.sh` 的密码生成与同步机制

```bash
ensure_secret_version() {
  local secret_id="$1"
  if ! gcloud secrets versions access latest --secret "${secret_id}" --project "$PROJECT_ID" >/dev/null 2>&1; then
    python -c 'import secrets; print(secrets.token_urlsafe(24), end="")' | \
      gcloud secrets versions add "${secret_id}" --project "$PROJECT_ID" --data-file=-
  fi
}
```

- **幂等**：已有版本则跳过（不覆盖已有密码，避免重复执行 bootstrap 导致 ClickHouse 与 Secret 不一致）。
- 管道 `python | gcloud --data-file=-` 让密码只存在于内存管道，不落盘、不进 shell 参数（一定程度上仍可能在进程列表，生产可用临时文件 600 权限 + trap 删除）。
- `make secrets`（[Makefile](../../../Makefile)）负责从 Secret Manager 同步到 Kubernetes：

```bash
kubectl create namespace lakehouse --dry-run=client -o yaml | kubectl apply -f -
WRITER_PW="$(gcloud secrets versions access latest --secret lakehouse-dev-clickhouse-password --project $PROJECT_ID)"
READER_PW="$(gcloud secrets versions access latest --secret lakehouse-dev-clickhouse-reader-password --project $PROJECT_ID)"
kubectl -n lakehouse create secret generic clickhouse-credentials \
  --from-literal=password="$WRITER_PW" --from-literal=reader_password="$READER_PW" \
  --dry-run=client -o yaml | kubectl apply -f -
```

- 该方式意味着密码明文会出现在执行者的 shell 变量与 Kubernetes Secret 的 etcd 存储中（etcd 静态加密由 GKE 默认提供）；合规要求更高时可改为 **Secret Manager CSI Driver / Secret Manager 插件** 直接挂载，或启用 etcd KMS 加密。
- `make helm-install` 依赖 `secrets` 目标，因此每次安装/升级都会先同步一次最新密码；如果密码刚轮换过，Helm upgrade 触发的滚动会让 Pod 读到新 Secret。

### 5.7 密码轮换流程（来自 docs/operations.md §5）

```mermaid
sequenceDiagram
    autonumber
    participant OPS as 运维
    participant SM as Secret Manager
    participant K8S as Kubernetes Secret
    participant CH as ClickHouse StatefulSet
    participant DF as Dataflow 作业

    OPS->>SM: versions add（新随机密码，旧版本保留）
    OPS->>K8S: make secrets（同步 clickhouse-credentials）
    OPS->>CH: kubectl rollout restart statefulset/clickhouse-server
    CH->>CH: 逆序滚动；新 Pod 用新密码探针 SELECT 1 成功
    OPS->>DF: drain 旧作业 + make stream-deploy（新 worker 读取最新密码）
    OPS->>SM: 确认无误后 versions disable 旧版本（保留回滚）
```

命令清单：

```bash
python -c 'import secrets; print(secrets.token_urlsafe(24), end="")' | \
  gcloud secrets versions add lakehouse-${ENVIRONMENT}-clickhouse-password --data-file=-
make secrets
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse rollout status statefulset/clickhouse-server
gcloud dataflow jobs drain <JOB_ID> --region="$REGION" && make stream-deploy
gcloud secrets versions disable <OLD_VERSION> --secret=lakehouse-${ENVIRONMENT}-clickhouse-password
```

- **只轮换 reader**：更新对应 Secret 版本 → `make secrets` → `rollout restart statefulset/clickhouse-server`（ConfigMap 的 `users-lakehouse.xml` 从环境变量读密码，重启生效）；不影响 Dataflow。
- **顺序为什么重要**：ClickHouse 新密码生效之前 Dataflow 不能切换；探针使用写入密码 `SELECT 1`，如果只改了 K8s Secret 而 ClickHouse 配置未热加载，探针失败 → Pod 不就绪 → 滚动卡住，这是"安全的失败"，便于发现问题。仓库没有实现 ClickHouse 的 `users.xml` 热加载 watch，因此重启是必须的。
- **桌面演练**：轮换前记录 `helm history` 与 `gcloud secrets versions list`，轮换后验证 `SELECT 1`、Dataflow 作业 Running、`system.replicas.is_readonly=0`。

### 5.8 无静态密钥、CMEK 与 VPC-SC 扩展

- **无静态密钥**：全仓库没有任何 `google_service_account_key` 资源；所有运行时身份要么是 SA 绑定（节点/Dataflow/Dataproc/Workflows/Scheduler），要么是 Workload Identity（ClickHouse）。审计命令：`gcloud iam service-accounts keys list --iam-account=<sa> --managed-by=user` 应为空。
- **CMEK 扩展**（[docs/security.md](../../security.md) §6）：为 GCS 桶（`encryption { default_kms_key_name }`）、Secret Manager（`replication { user_managed { replicas { ... customer_managed_encryption {...} } } }`）、GKE 节点盘（`boot_disk_kms_key`）和 ClickHouse PVC（自定义 StorageClass + `kmsKeyName` 参数）配置 Cloud KMS 密钥；需给 GCS/Compute 服务代理授予 `roles/cloudkms.cryptoKeyEncrypterDecrypter`。要点：密钥环与业务同区域、开启 90 天轮换或自动轮换、禁用 CMEK 密钥前先确认没有资源依赖。
- **VPC Service Controls**：把 GCS、BigLake、Pub/Sub、Dataflow、Artifact Registry 放进同一个 **Service Perimeter**，阻止数据越界外流（如把 GCS 对象复制到边界外项目）；需要配合 Access Context Manager 的访问级别（IP/设备/身份）；注意 Dataflow 与 Dataproc 在边界内运行需要正确的 SA 与 `restricted_services` 列表，且别忘了 DNS、Artifact Registry、Cloud Logging 等依赖服务通常也要纳入或配置 egress 规则。VPC-SC 与本仓库的 ILB/同 VPC 设计天然契合，因为数据面不出 VPC。
- **Organization Policy / IAM Conditions**：可选增强，例如禁止创建 SA key（`constraints/iam.disableServiceAccountKeyCreation`）、禁止外部 IP（`constraints/compute.vmExternalIpAccess` 设为仅允许特定实例）。

---

## 第 6 章 GCS Lakehouse 存储

### 6.1 桶配置与背后的原因

```hcl
resource "google_storage_bucket" "lake" {
  name                        = local.bucket_name           # <project>-lakehouse-<env>
  location                    = var.region                 # asia-east1（区域桶）
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true                       # 仅 IAM，不使用 ACL
  public_access_prevention    = "enforced"                 # 即使误授 allUsers 也拒绝公开
  force_destroy               = false                      # 非空桶 destroy 报错，保护数据
  versioning { enabled = true }
  labels = var.labels                                      # app=lakehouse
  # + 4 条 lifecycle_rule（见 6.3）
}
```

| 配置 | 为什么 | 生产影响 |
| --- | --- | --- |
| `uniform_bucket_level_access = true` | 统一用 IAM 控制访问，禁用对象级 ACL，防"单对象公开" | 与桶级 IAM 绑定（streaming/batch admin、orchestrator/clickhouse viewer）配合 |
| `public_access_prevention = "enforced"` | 兜底防公网泄露（即使有人绑 `allUsers/allAuthenticatedUsers` 也会拒绝） | 无法对外发布数据（符合内网 Lakehouse 定位） |
| `versioning { enabled = true }` | 对象误删/覆盖可恢复（旧版本用 generation 访问） | 旧版本产生存储成本，由生命周期规则控制 |
| `force_destroy = false` | Terraform 不会清空并删桶 | `make tf-destroy` 会在桶处失败，需要人工决策 |
| `location = var.region` | 与 GKE、Dataflow、Dataproc 同区域，降低延迟与流量费用 | 单可用区 GKE 在同一区域内；若跨区访问会有费用与延迟 |
| `storage_class = "STANDARD"` | 默认标准类，生命周期再降冷 | 热数据（当日写入）读取延迟低 |

### 6.2 对象布局与各前缀职责

| 前缀 | 写入方 | 内容 | 生命周期 / 保留 |
| --- | --- | --- | --- |
| `bronze/events/` | Dataflow（60s 窗口 Parquet） | 原始事件（按 `event_type` / 窗口分区，Zstd Parquet） | 30 天转 Nearline、90 天转 Coldline；事实源 |
| `lakehouse/` | Dataproc（Iceberg 写入） | Iceberg 表 `silver.events` 的数据文件、manifest、metadata（catalog `--default-location gs://<bucket>/lakehouse`） | 由 Iceberg `expire_snapshots`（保留 7 天/最近 5 个快照）维护 |
| `temp/` | Dataflow（streaming/staging）、临时操作 | 临时文件 | 7 天后自动删除（`matches_prefix = ["temp/"]`, `age = 7`） |
| `deadletter/events/` | Dataflow（解析失败） | 无法解析/超长字段的消息 | 无自动清理规则，由运维检查后手工处理；建议后续加保留规则 |
| `pipelines/` | `bootstrap.sh` / `make publish-batch` | `bronze_to_iceberg.py`、`iceberg_maintenance.py` | 小文件，无规则；Dataproc 按需读取 |

**目录与分区设计要点**：

- bronze 文件按时间窗口命名，批处理用 `--lookback-hours=24` 只扫描最近 24 小时"修改过"的对象（上游延迟可调大）；窗口粒度（60s）与文件大小需权衡：太小 → 小文件多、list/读元数据开销大；太大 → 延迟高、失败重试成本高。`docs/operations.md` §6 指出数据量增大后优先保留默认窗口，靠每周维护合并 silver 小文件；bronze 文件过多时可增大 `--bronze_window_seconds`（需更新 Dataflow）。
- Iceberg 的 `warehouse` 是 `bl://projects/<project>/catalogs/<catalog_id>`（虚拟 URI），物理文件落在 catalog 默认位置 `gs://<bucket>/lakehouse`；元数据由 BigLake Metastore 托管，**没有自建 HMS / Postgres**。

### 6.3 生命周期规则与状态迁移

[storage.tf](../../../infra/storage.tf) 的四条 `lifecycle_rule`：

| # | 条件 | 动作 | 目的 |
| --- | --- | --- | --- |
| 1 | `age = 30` 且 `matches_prefix = ["bronze/"]` | `SetStorageClass` → `NEARLINE` | 30 天后访问频率低，降冷约 50% 存储费（示例量级，以官方价格为准） |
| 2 | `age = 90` 且 `matches_prefix = ["bronze/"]` | `SetStorageClass` → `COLDLINE` | 90 天后更冷，价格更低 |
| 3 | `age = 7` 且 `matches_prefix = ["temp/"]` | `Delete` | 清理 Dataflow staging/temp |
| 4 | `num_newer_versions = 3` 且 `with_state = "ARCHIVED"` | `Delete` | 任意前缀的非当前版本只保留最近 3 个，控制版本化成本 |

```mermaid
stateDiagram-v2
    [*] --> Standard: 对象写入（bronze/ 或 temp/）
    Standard --> Nearline: age ≥ 30 且前缀 bronze/（规则1）
    Nearline --> Coldline: age ≥ 90 且前缀 bronze/（规则2）
    Standard --> Deleted: age ≥ 7 且前缀 temp/（规则3）
    Standard --> Archived: 对象被覆盖/删除（版本化生成旧版本）
    Archived --> Deleted: 存在 ≥3 个更新的非当前版本（规则4）
    Coldline --> [*]: 桶删除（需先人工清空）
```

**成本陷阱（必须理解）**：

- Nearline 最短存储期 30 天、Coldline 90 天：提前删除/覆盖会产生**提前删除费用**（按剩余天数差额），所以规则 4 可能对冷存储旧版本产生少量费用；如果旧版本大多来自覆盖写入且频繁变化，冷数据可能并不划算。
- **降冷转换本身有一次 Class A 操作费用**；**读取 Coldline/Nearline 有检索费用**（按 GiB）；访问频繁的数据被降冷会导致"存储省了、读取更贵"。对 bronze 而言，批处理只回看 24h 热数据，历史数据几乎只用于重算/审计，降冷非常划算。
- **版本化会让每次覆盖都产生一个新版本并计费**：Dataflow 写入新对象一般不覆盖（窗口独立命名），但 `pipelines/` 覆盖发布、Iceberg 元数据频繁更新（`metadata.json` 每次 commit 新文件，旧元数据成为非当前版本）会被规则 4 限制在 3 个版本内——这是规则 4 存在的主要理由。
- 生命周期规则通常在写入后 **24–48 小时**内生效（GCS 对对象按日评估），不是精确实时。

### 6.4 存储类与成本决策

| 存储类 | 最小存储期 | 适用 | GCS 检索/操作特性 |
| --- | --- | --- | --- |
| STANDARD | 无 | 热数据、当日 bronze、Iceberg 当前快照 | 无检索费，延迟最低 |
| NEARLINE | 30 天 | 月度级备份、30 天以上的 bronze | 有检索费 |
| COLDLINE | 90 天 | 季度/年度级、90 天以上 bronze | 有检索费，延迟较高（毫秒级但 SLA 低） |
| ARCHIVE | 365 天 | 合规归档（本仓库未用） | 最低单价、最长取回时间 |

- GCS 计费三要素：**存储（GiB-月）** + **操作（Class A：写/list 等；Class B：读等）** + **网络出口**（同区域 GCE 读 GCS 走 Google 内部，通常无出网费用，跨区有）。
- 生命周期规则只降低存储成本，不会降低"频繁 list/读"的操作成本。批处理每次 `lookback` 都会 list `bronze/events` 前缀——如果前缀下对象数达数十万，list 的 Class A 操作与延迟都会成为瓶颈。缓解：按日期前缀组织（`bronze/events/dt=YYYY-MM-DD/...`）或依赖 lookback 过滤 + 调整窗口减少文件数（具体布局由流式管道决定，本课程不展开）。
- 请求速率：GCS 按前缀分片，单前缀写 QPS 建议控制在一定范围内（官方建议从 1,000 写 QPS 起步并逐步提升）；本仓库的写入量远低于此，但 Iceberg 的 metadata 频繁更新集中在同一 prefix 时要注意 commit 冲突（Iceberg 乐观并发，需要重试）。

### 6.5 数据保护：版本化、软删除与 CMEK

- **版本化 + 规则 4** 构成"误删可恢复、旧版本不无限增长"的组合。恢复示例：

```bash
gcloud storage ls --versions gs://$BUCKET/bronze/events/ | head -20
gcloud storage cp "gs://$BUCKET/bronze/events/<object>#<generation>" gs://$BUCKET/bronze/events/<object>
```

- **软删除（Soft Delete）**：GCS 桶默认有 7 天的软删除窗口（被删除/覆盖的对象在窗口内只能被恢复，不能被永久删除），桶级 `soft_delete_policy` 可调整 `retention_duration` 或关闭。它与版本化互补：软删除防"删除动作立即生效"，版本化防"删除/覆盖后数据消失"。注意软删除期间被删对象仍计费。Terraform 中可通过 `soft_delete_policy` 块配置（仓库未设置，使用默认）。
- **保留策略/对象锁定（WORM）**：审计或合规要求不可篡改时可启用 `retention_policy`（桶级）或对象保留；注意一旦启用，删除成本与灵活性显著下降，应单独建桶而不是给所有数据加锁。
- **CMEK**：`encryption { default_kms_key_name = "projects/.../locations/.../keyRings/.../cryptoKeys/..." }` 让对象用客户管理的 KMS 密钥加密；需给 GCS 服务代理授权。若密钥被禁用/销毁，对象不可读，所以密钥生命周期管理要纳入 DR。

### 6.6 各管道的最小 IAM 角色

| 身份 | 桶级角色 | 依据 |
| --- | --- | --- |
| `lakehouse-streaming` | `roles/storage.objectAdmin` | 读写 bronze、deadletter、temp；创建/覆盖对象 |
| `lakehouse-batch` | `roles/storage.objectAdmin` | 读写 `lakehouse/` Iceberg 文件、读 bronze、写元数据相关对象 |
| `lakehouse-orchestrator` | `roles/storage.objectViewer` | 提交 Dataproc batch 时检查 `mainPythonFileUri` 可读 |
| `lakehouse-clickhouse` | `roles/storage.objectViewer` | 只读（如需从 GCS 回灌/读取） |
| `lakehouse-nodes` | 无桶权限 | 节点不需要访问数据桶 |

复核建议：`storage.objectAdmin` 包含 `objects.create/get/list/delete` 与 `objects.update`，但不含桶 IAM/配置（`storage.admin` 才有），符合"数据面可写、控制面不可改"。若要求更细，可拆成 `objectCreator` + `objectViewer`（无删除）作为读写分离；但 Iceberg 重写/清理需要删除，所以 batch 保持 admin 是合理取舍。

### 6.7 备份、恢复与演练

```mermaid
flowchart TB
    START["发现数据问题"] --> Q1{"问题类型?"}
    Q1 -->|"GCS 对象误删/覆盖"| R1["列出旧版本 generation"] --> R2["gcloud storage cp 指定 #generation 恢复"]
    Q1 -->|"Iceberg 表数据错误"| R3["Iceberg 时间旅行<br/>SELECT ... VERSION AS OF <snapshot>"] --> R4{"确认快照正确?"}
    R4 -->|"是"| R5["CALL rollback_to_snapshot（若 catalog 支持）<br/>否则从快照导出重建"]
    R4 -->|"否"| R6["从 bronze 重跑 bronze_to_iceberg.py<br/>增大 --lookback-hours"]
    Q1 -->|"ClickHouse 节点/PVC 丢失"| R7["多副本：删异常 PVC + 重启 Pod，副本自动补齐<br/>单副本：重灌（bronze 回放）"]
    Q1 -->|"Terraform state 损坏"| R8["从 state 桶取的旧 generation<br/>gcloud storage cp 恢复 .tfstate"]
```

- **事实源原则**：bronze 与 Iceberg 在 GCS 是事实源，ClickHouse 可由 bronze 重建（`docs/operations.md` §3）。因此"备份"的核心是 GCS 版本化 + Iceberg 快照保留，而不是给 ClickHouse 做磁盘快照。
- **季度演练脚本化**：建议每季度做一次恢复演练——从旧 generation 恢复一个删掉的 bronze 对象；用 `VERSION AS OF` 查询历史快照；在 dev 环境删一个 ClickHouse Pod 观察自动恢复；从 GCS 取一版旧 state 并在独立目录 `terraform init` + `plan` 验证可用性。演练结果记录到运维日志（RTO 与成功率）。

### 6.8 第 6 章自检

1. `public_access_prevention = "enforced"` 与 UBLA 的区别？（答：UBLA 是访问控制模型（只用 IAM，禁用 ACL）；PAP 是自上而下的禁用公开访问开关。）
2. 为什么 `temp/` 7 天删除而 `bronze/` 只降冷不删除？（答：temp 是可重建的临时数据；bronze 是事实源，用于重算与审计。）
3. 规则 4 为什么要限制非当前版本数量？（答：版本化下每次覆盖/修改都会产生旧版本并计费；保留最近 3 个兼顾恢复与成本。）
4. `bronze/` 转 Nearline 后读取会产生什么额外费用？（答：检索（restore/retrieval）费用，按读取量计。）

---

## 第 7 章 可观测性与 SRE

### 7.1 三类信号在本仓库的落点

| 信号 | 载体 | 仓库配置 | 用途 |
| --- | --- | --- | --- |
| Metrics | Cloud Monitoring 内置指标（Pub/Sub、GKE、Dataflow、Dataproc）+ GMP 自定义指标（ClickHouse） | [monitoring.tf](../../../infra/monitoring.tf) 两条告警；`podmonitoring.yaml` + `gke.tf` 的 `managed_prometheus` | 告警、看板、容量趋势 |
| Logs | Cloud Logging（`k8s_container`、`dataflow_step`、`dataproc_batch`、`workflows.googleapis.com` 等） | 无需额外配置（GKE、Dataflow、Dataproc 默认写入）；节点 SA 有 `logging.logWriter` | 排障、审计 |
| Traces | Cloud Trace（可选） | 仓库未接入 | 端到端延迟分析（演进项） |

**陷阱**：Node 与 Pod stdout/stderr 的日志由 GKE 自动采集到 `k8s_container`；ClickHouse 的 `system.query_log` 表记录 SQL 级行为，是"应用层日志"，不要与 Cloud Logging 混淆。Cloud Logging 保留期默认 30 天（`_Default` 桶），审计要求更久需配置日志汇聚（Log Router sink）到专用桶或 BigQuery。

### 7.2 仓库中的两条告警策略

| 告警 `display_name` | 条件过滤器 / 阈值 / 持续时间 | 通知 | 对应 runbook |
| --- | --- | --- | --- |
| `lakehouse-<env>: events DLQ has messages` | `resource.type="pubsub_subscription"` 且 `subscription_id="lakehouse-<env>-events-dlq-sub"` 且 `num_undelivered_messages` **> 0**，`duration=0s`，对齐 60s `ALIGN_MAX` | `var.alert_notification_channel_ids` | [docs/operations.md](../../operations.md) §7.1 |
| `lakehouse-<env>: stream subscription backlog high` | 同资源类型，`subscription_id="lakehouse-<env>-events-stream"`，`num_undelivered_messages` **> `stream_backlog_alert_threshold`（默认 10000）**，`duration=300s` | 同上 | 同上 §7.4 |

- `combiner = "OR"` 只有一个条件，写 `OR` 是模板习惯；多条件时才是真逻辑运算。
- `documentation.content` 内嵌了处置提示（中文 markdown），在通知里直接可见——这是"告警即 runbook 入口"的写法。
- **`alert_notification_channel_ids` 默认为空 `[]`**：告警策略会创建并显示在 Monitoring 中，但**不会发送任何通知**。生产必须通过 Console 创建 Notification Channel（email/PagerDuty/Slack/Webhook），把 channel 的 `projects/<p>/notificationChannels/<id>` 写进 `terraform.tfvars` 再 apply。
- 这两条告警只覆盖"入湖链路健康"；ClickHouse 侧指标（失败查询、复制延迟、part 数量）目前只有 GMP 指标暴露，**没有对应的告警策略**——这是平台演进的高价值补充点（见 7.4 的指标列表）。
- 告警 `duration=0s` 对 DLQ 意味着"出现即告警"，适合"死信应当为零"的语义；`duration=300s` 对积压意味着"持续 5 分钟才告警"，避免尖峰误报。

### 7.3 Cloud Logging 查询速查

```bash
# ClickHouse / Keeper 容器日志（整个 lakehouse namespace）
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse"' --limit=50
# 只看向量 server 容器
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse" AND resource.labels.container_name="clickhouse"' --limit=20
# Dataflow worker 错误
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50
# Dataproc Serverless 错误
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50
# Workflows 执行日志（按 workflow 名过滤）
gcloud logging read 'resource.type="workflows.googleapis.com/Workflow" AND resource.labels.workflow_id="lakehouse-dev-spark-batch"' --limit=20
```

- Logging 查询语言（LQL）常用组合：`resource.type` + `resource.labels.*` + `severity>=ERROR` + 文本 `"关键字"`；时间范围用 `--freshness=1h` 或 `timestamp>="2026-01-01T00:00:00Z"`。
- 写监控看板前先在 Logs Explorer 验证过滤器，再固化为告警或基于日志的指标（log-based metric）。

### 7.4 GKE Managed Prometheus 与 ClickHouse 指标

链路：`gke.tf` `monitoring_config { managed_prometheus { enabled = true } }` → 集群内 GMP 以 **Managed Collection** 模式运行 → 读取 `PodMonitoring`（prod overlay 创建，`interval: 30s`、`path: /metrics`、`port: 9363`、`timeout: 10s`）→ 抓取 ClickHouse 的 `/metrics`（`configmap-server.yaml` 的 `<prometheus>` 段开启 `metrics`=true, `asynchronous_metrics`=true, `events`=true, `errors`=true, `histograms`=true）→ 指标写入 Cloud Monitoring，资源类型为 `prometheus_target`，指标名形如 `prometheus.googleapis.com/ClickHouseMetrics_Query/gauge`（以 Metrics Explorer 自动补全为准）。

| 指标（Prometheus 名） | 含义 | 建议告警/看板 |
| --- | --- | --- |
| `ClickHouseProfileEvents_FailedInsertQuery` | 失败 INSERT 计数 | rate > 0 告警（写入链路故障） |
| `ClickHouseProfileEvents_FailedSelectQuery` | 失败 SELECT 计数 | rate > 0 告警（查询/权限/超时） |
| `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay` | 复制最大绝对延迟（秒） | 持续 > 60s 告警（复制卡住/Keeper 问题） |
| `ClickHouseAsyncMetrics_MaxPartCountForPartition` | 单分区最多 part 数 | 持续 > 300 排查合并（见运维手册巡检 SQL） |
| `ClickHouseMetrics_Query` | 当前并发查询数 | 对比 `max_concurrent_queries` 评估水位 |

- 验证抓取：`kubectl -n lakehouse exec clickhouse-server-0 -- curl -s localhost:9363/metrics | grep -E 'FailedInsertQuery|ReplicasMaxAbsoluteDelay'`；若 dev 环境没开 PodMonitoring，`curl` 仍有输出（容器暴露），只是云端无指标——这也说明**"应用暴露"与"平台抓取"是两个开关**。
- Keeper 无 `/metrics` 暴露，其健康通过 `tcpSocket:9181` 探针与 server 的 `system.replicas.is_readonly` 间接观察；演进项：启用 Keeper Prometheus 端点或基于 `system.zookeeper` 查询做巡检。

### 7.5 观测流水线与告警到 runbook 的闭环

```mermaid
flowchart LR
    subgraph WORKLOAD["工作负载"]
        CH["ClickHouse :9363/metrics"]
        DF["Dataflow（内置指标 + 日志）"]
        PS["Pub/Sub（num_undelivered_messages）"]
        K8S["GKE 系统指标 / k8s_container 日志"]
    end
    PM["PodMonitoring（prod）"] --> GMP["GMP Managed Collection"]
    CH --> PM
    GMP --> CM["Cloud Monitoring"]
    DF --> CM
    PS --> CM
    K8S --> CL["Cloud Logging"]
    DF --> CL
    CM --> POL["Alert Policies<br/>dlq_backlog / stream_backlog / （演进）ClickHouse 指标"]
    POL --> CHN["Notification Channels<br/>alert_notification_channel_ids"]
    CHN --> ONCALL["值班/邮件/PagerDuty"]
    ONCALL --> RB["docs/operations.md §7<br/>7.1 DLQ / 7.2 CH / 7.3 Dataflow / 7.4 积压 / 7.5 批处理"]
    CL --> RB
```

### 7.6 SLI / SLO 设计（面向 Lakehouse）

| SLI | 定义与测量方式 | 建议 SLO（示例起始值） | 关联告警/信号 |
| --- | --- | --- | --- |
| **新鲜度（Freshness）** | 事件从 `ts`/发布到可查询的延迟：对比 Pub/Sub `oldest_unacked_message_age`、Dataflow System Lag 与 ClickHouse `max(ts)` | 99% 的分钟级窗口延迟 < 30s（可按业务调整） | `stream_backlog`、System Lag 看板 |
| **实时查询可用性** | 经 ILB 对 `SELECT 1` 探活的成功率（黑盒探针）或 `FailedSelectQuery` 比例 | 99.9%（月） | GMP `FailedSelectQuery`、ILB 健康 |
| **数据完整性（DLQ 为零）** | DLQ 订阅 `num_undelivered_messages == 0` 且 `deadletter/events/` 无新增 | 100%（任何死信都是事件） | `dlq_backlog` |
| **批处理及时性** | 每日 `lakehouse-<env>-spark-batch` 工作流在 UTC 04:00 前成功（`gcloud workflows executions list`） | 99% 的日期 | Workflow 执行状态、Dataproc batches |
| **复制健康** | `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay` 采样最大值 | p99 < 60s | GMP（待补告警） |
| **成本效率**（可选） | 每百万事件成本 = 月度账单 / 事件量 | 环比波动 < 20% | 预算告警 |

**错误预算（Error Budget）**：以 99.9% 月可用性为例，每月约 43 分钟不可用预算。预算消耗 > 50% 时冻结非紧急变更、> 100% 时做故障复盘并优先稳定性工作。新鲜度 SLO 的预算应结合业务（实时看板 vs 离线报表容忍度完全不同）。

### 7.7 容量规划

- **GKE**：`kubectl top nodes`、`kubectl -n lakehouse top pods`、GMP 中节点 CPU/内存 requests 利用率；关注 `clickhouse` 池是否因 requests 无法满足而触发扩容到 `max_nodes` 上限（届时新 Pod Pending）。
- **ClickHouse**：`system.parts` 每分区 part 数、`system.disks` 磁盘使用率（PVC 500Gi）、`system.query_log` 慢查询；TTL 90 天意味着稳态磁盘 ≈ 日增量 × 90，加上合并临时空间（建议 ≥ 1.3 倍），据此推算 `server.storage` 与 PVC 扩容节奏。
- **Pub/Sub**：`num_undelivered_messages`、`oldest_unacked_message_age`；保留 7 天，突发流量时决定 `STREAM_MAX_WORKERS`。
- **Dataflow**：System Lag、worker 数量（上限 `STREAM_MAX_WORKERS`，默认 2 台 `n1-standard-2`，磁盘 30GB）、`ClickHouseWriter` 错误率。
- **Dataproc**：每日批处理读取的文件数（lookback 24h × 60s 窗口 × 分片数）与 DCU 用量；`batch_lookback_hours` 越大扫描越多。
- **GCS**：`gcloud storage du -s gs://$BUCKET/bronze/events` 监控增长；对照生命周期降冷比例。
- **Keeper**：3 副本时磁盘主要存协调日志与快照（20Gi prod），长期关注 `coordination/log` 大小。

### 7.8 第 7 章自检

1. 为什么配置了告警策略却收不到通知？（答：`alert_notification_channel_ids` 默认为空，需创建 Notification Channel 并填入 tfvars。）
2. PodMonitoring 与 `server.metrics.enabled` 的关系？（答：后者让容器在 9363 暴露指标；前者让 GMP 抓取。dev 默认只暴露不抓取，prod overlay 两者都开。）
3. 如何证明"批处理每天成功"？（答：Workflow 执行历史为 SUCCEEDED 且时间戳早于 04:00 UTC；失败时执行状态 FAILED 且 raise 了 Dataproc 错误。）

---

## 第 8 章 Artifact Registry 与供应链安全

### 8.1 私有镜像仓库与漏洞扫描

[storage.tf](../../../infra/storage.tf)：

```hcl
resource "google_artifact_registry_repository" "images" {
  project       = var.project_id
  location      = var.region
  repository_id = "lakehouse"
  format        = "DOCKER"
  mode          = "STANDARD_REPOSITORY"
  labels        = var.labels
}
```

- 输出 `artifact_registry_repository` = `<region>-docker.pkg.dev/<project>/lakehouse`（环境变量 `$REPO`）。
- 启用的扫描相关 API（[main.tf](../../../infra/main.tf)）：`containerscanning.googleapis.com`、`containeranalysis.googleapis.com`。Artifact Registry 对推送的镜像自动进行 Artifact Analysis 漏洞扫描（OS 包与语言包），结果通过 Cloud Console 或 `gcloud artifacts docker images list --show-occurrences` 查看。
- 参考同步与扫描命令（[docs/security.md](../../security.md) §2.1，需 Docker 与网络）：

```bash
docker pull clickhouse/clickhouse-server:26.3
docker tag  clickhouse/clickhouse-server:26.3 ${REPO}/clickhouse-server:26.3
docker push ${REPO}/clickhouse-server:26.3
gcloud artifacts docker images scan ${REPO}/clickhouse-server:26.3 --location=${REGION} --format=json
```

- 通过后把 `values.yaml` 中 `image.repository` 改为 `${REPO}/clickhouse-server` 并写入扫描对应 digest。节点拉取私有仓库需要 `lakehouse-nodes` 的 `roles/artifactregistry.reader`（已授予）；同一区域 GKE 走 Private Google Access，不消耗 NAT。

### 8.2 镜像供应链的四道闸门

```mermaid
flowchart LR
    UP["上游官方镜像<br/>clickhouse/clickhouse-server:26.3<br/>clickhouse/clickhouse-keeper:26.3"] -->|"docker pull/tag/push 或同步"| AR["Artifact Registry<br/>${REPO}"]
    UP --> PIN["make pin-images<br/>scripts/pin-images.py"]
    PIN -->|"解析 manifest digest 并写回"| V["charts/clickhouse/values.yaml<br/>digest: sha256:..."],
    V --> GATE{"scripts/check-images.py"}
    GATE -->|"默认模式：禁止 :latest / 无 tag；digest 空则 WARN"| PASS1["通过（dev 可用）"]
    GATE -->|"REQUIRE_DIGEST=1：digest 空直接 ERROR exit 1"| PASS2["严格门禁（生产发布）"]
    AR --> GATE
    GATE --> HELM["helm upgrade --install<br/>镜像引用 repo:tag@digest"]
    HELM -->|"可选：enable_binary_authorization=true"| BA["Binary Authorization<br/>仅允许有证明的镜像"]
    BA --> POD["GKE 创建 Pod"]
```

| 闸门 | 位置 | 检查内容 | 失败行为 |
| --- | --- | --- | --- |
| 1. 准入规则 | `check-images.py` 默认 | `tag` 必须显式且 ≠ `latest` | `exit 1` |
| 2. digest 锁定 | `check-images.py` + `REQUIRE_DIGEST=1` | `digest` 不能为空 | 默认 WARN；严格模式 `exit 1` |
| 3. 漏洞扫描 | Artifact Analysis（云端） | 高危/严重 CVE | 人工/流程拦截（文档要求"只允许无高危/严重漏洞的 digest 上线"） |
| 4. 部署校验 | Binary Authorization（可选，默认关闭） | 镜像是否有合规证明 | Pod 创建被拒 |
| 5. 依赖 CVE | CI `pip-audit` | `apache-beam[gcp]==2.78.0`、`clickhouse-connect==1.14.0` 的已知 CVE | CI 失败 |

### 8.3 `pin-images.py` 的机制与边界

- **做什么**：用标准库 `urllib` 访问 `https://auth.docker.io/token` 换取 pull token → `GET https://registry-1.docker.io/v2/<repository>/manifests/<tag>`，`Accept` 同时声明 OCI index、Docker manifest list、manifest v2（优先拿到**多架构 manifest list 的 digest**）→ 取响应头 `Docker-Content-Digest`（缺失时用响应体 sha256）→ 逐行正则扫描 values 文件（`repository:`、`tag:`、`digest:`），只在 `clickhouse/*` 仓库上写回 `digest: "sha256:..."`。
- **幂等**：已有 digest 的行不重复请求（`digest = current or resolve_digest(...)`），已锁定则跳过——适合放进 CI 或本地重复运行。
- **边界**：只支持 Docker Hub 的 `clickhouse/*` 镜像；若 `repository` 指向 Artifact Registry（含 `/` 且不以 `clickhouse/` 开头）会打印 `skip non Docker Hub image` 并跳过。迁移到 AR 后需要扩展该脚本（用 `gcloud artifacts docker images describe ... --format="value(image_summary.digest)"`）或在 AR 中使用不可变 tag。
- `make pin-images` 实际命令：`python scripts/pin-images.py charts/clickhouse/values.yaml`，需要外网访问 Docker Hub（或 `HTTPS_PROXY`）。

### 8.4 `check-images.py` 与 `REQUIRE_DIGEST`

```python
require_digest = os.environ.get("REQUIRE_DIGEST", "0") == "1"
# tag 为空或 "latest" → errors（总是 exit 1）
# digest 为空 → REQUIRE_DIGEST=1 时 errors，否则 warnings
```

- **默认模式**（CI 现状）：`python scripts/check-images.py charts/clickhouse/values.yaml`。未 pin 时输出 `WARN clickhouse/clickhouse-server:26.3 has no digest pinned (run: make pin-images)`，然后 `image checks passed`，退出码 0。
- **严格模式**：`REQUIRE_DIGEST=1 python scripts/check-images.py charts/clickhouse/values.yaml`，未 pin 直接 `ERROR ... exit 1`。CI 注释说明：执行 `make pin-images` 并提交 digest 后，可在仓库变量设置 `REQUIRE_DIGEST=1` 开启严格门禁。
- 正则的注意点：脚本按行匹配 `^\s*tag:\s*"?([^"\s]*)"?\s*$`，因此 values 文件里的 `tag: "26.3"` 必须保持字符串形式（YAML 若写成 `26.3` 数字，仍能被该正则捕获，但如果写成带注释的 `tag: "26.3" # comment` 则不会匹配——改 values 时保持行格式干净）。`repository:` 行不要求带引号（`(\S+)`），`digest:` 行要求双引号（`"([^"]*)"`），所以 digest 必须写成 `digest: "sha256:..."`。

### 8.5 依赖与代码供应链

- **streaming 依赖**：`pipelines/streaming/requirements.txt` 精确版本锁定；CI `pip-audit -r pipelines/streaming/requirements.txt` 失败即红；升级流程：改版本 → 单测 → PR → CI → `make stream-update` 灰度。
- **哈希锁（演进）**：用 `pip-compile --generate-hashes` 生成带哈希 requirements，Dataflow 参数改用哈希锁文件；这能防"同名同版本不同内容"的供应链投毒，但需额外验证 Dataflow 对 `--requirements_file` 哈希格式的兼容性。
- **PySpark / Iceberg**：仅用官方 `iceberg-spark-runtime` 与 `iceberg-gcp-bundle`；版本集中在 `infra/variables.tf`（`iceberg_spark_runtime`、`iceberg_gcp_bundle`）与 `Makefile` 的 `WORKFLOW_PROPERTIES`，**两边必须同步修改**（README 已列为已知限制；`dataproc_runtime_version` 与 runtime 坐标需成对匹配）。
- **SBOM（演进）**：Artifact Analysis 支持为镜像与 Maven/Go/Python 生成 SBOM；对自研镜像可用 `gcloud artifacts sbom export` 导出，纳入合规归档；本仓库使用官方镜像，优先关注上游 CVE 与 digest 锁定。
- **单测**：24 个 Python 单测覆盖转换逻辑边界与脚本门禁（`make test`），CI 必跑——供应链安全不只是镜像，还包括"改动能被测试阻断"。

### 8.6 CI 流水线（`.github/workflows/ci.yml`）

```mermaid
flowchart LR
    T["触发：push / pull_request"] --> J["job: validate (ubuntu-latest)<br/>permissions: contents: read"]
    J --> S1["checkout@v4 + setup-python@v5 (3.12)<br/>+ hashicorp/setup-terraform@v3 (1.14.3) + azure/setup-helm@v4"]
    S1 --> S2["python -m unittest discover -s tests -v"]
    S2 --> S3["pip install pip-audit<br/>pip-audit -r pipelines/streaming/requirements.txt"]
    S3 --> S4["terraform fmt -check -recursive infra"]
    S4 --> S5["terraform -chdir=infra init -backend=false -input=false<br/>terraform -chdir=infra validate -no-color"]
    S5 --> S6["helm lint（默认 + prod）"]
    S6 --> S7["helm template（默认 + prod）> /dev/null"]
    S7 --> S8["python scripts/check-images.py charts/clickhouse/values.yaml"]
    S8 --> OK["全绿"]
```

- 流水线**没有部署步骤**，也不访问 GCP 凭据：`terraform init -backend=false` 不读远端 state；所有检查都是静态的、可本地复现（`make test`、`make lint`、`make cve`）。
- 顺序由快到慢：单测 → CVE → fmt → validate → helm → 镜像检查，快速失败节省 runner 时间（实际上每一步都是独立 step，失败即停）。

### 8.7 加固 GitHub Actions（从现状到生产）

| 风险 | 现状 | 加固措施 |
| --- | --- | --- |
| Action 被篡改（tag 可被移动） | `actions/checkout@v4`、`azure/setup-helm@v4` 等用主版本 tag | **固定到完整 commit SHA**（`uses: actions/checkout@<40位sha> # v4.x.y`），并用 Dependabot 更新 |
| 令牌权限过大 | 已设置顶层 `permissions: contents: read` | 保持最小权限；部署 job 单独设 `id-token: write`（OIDC），不设 `contents: write` |
| 长期云凭据泄露 | 无云部署步骤 | 若将来加部署 job：使用 **Workload Identity Federation**（`google-github-actions/auth`）换取短期凭据，禁止在 Secrets 中存 SA JSON key |
| 未评审即部署到生产 | 无部署 | GitHub Environments 设置 required reviewers / 等待计时器；生产环境保护分支 |
| 依赖 PR 自动合并 | 无 | 启用 Dependabot + branch protection + CODEOWNERS（`docs/security.md` §2.4 提到依赖清单/Chart 变更需 Code Owner 评审） |
| 不可信 PR 访问密钥 | 无密钥 | 不要给 `pull_request_target` 加密钥；fork PR 默认无 Secrets |

### 8.8 安全控制清单（与 [docs/security.md](../../security.md) §7 对齐）

| 控制项 | 仓库实现 | 上线前检查 |
| --- | --- | --- |
| 非 root / 只读根 / drop ALL / seccomp | Chart `securityContext`（见 4.7） | `kubectl get pod -o yaml` 抽查 |
| 默认用户仅本机 | `users-default.xml` `replace="replace"` | 从其他 Pod 尝试 `--user default` 应失败 |
| 读写账号分离 | `lakehouse`（写）/`reader`（readonly profile） | BI 只拿 reader 密码 |
| 网络最小暴露 | 私有节点 + ILB + NetworkPolicy + `loadBalancerSourceRanges`（prod） | `allowedCidr` 与来源网段匹配 |
| 无静态密钥 | 无 SA key；WI 绑定 ClickHouse | `gcloud iam service-accounts keys list` |
| Secret 不进 Git/state | bootstrap 注入版本；values 无明文 | `git grep -i password` 应只有变量名/Secret 名 |
| 镜像不可变 + 扫描 | digest 锁定、AR、Artifact Analysis | `REQUIRE_DIGEST=1` 通过 |
| 删除保护 | prod `deletion_protection=true`；桶 `force_destroy=false` | 审阅 tfvars |
| 控制面收敛 | `master_authorized_cidrs` 收紧 | `gcloud container clusters describe` |
| 审计与告警 | 告警策略 + 通知渠道；可加 Cloud Audit Logs 数据访问日志 | `alert_notification_channel_ids` 非空 |

### 8.9 第 8 章自检

1. 镜像 tag 已固定为 `26.3`，为什么还要 digest？（答：tag 可变（重新推送会指向不同内容）；digest 内容寻址不可变，保证部署的字节就是扫描过的字节。）
2. `REQUIRE_DIGEST=1` 在 CI 未设置时会怎样？（答：digest 为空只 WARN，不失败——首装前 `values.yaml` 的 `digest: ""` 是合法的 dev 状态。）
3. 为什么 `check-images.py` 的正则要求 `digest:` 带双引号？（答：其 `DIGEST_RE` 为 `^\s*digest:\s*"([^"]*)"\s*$`，不带引号不会被识别，严格模式下会漏检；保持 `digest: "sha256:..."` 格式。）

---

## 第 9 章 成本与 FinOps

> 本章不引用具体单价（价格随区域/SKU/合约变化），而是给出**计费要素 + 驱动因子 + 仓库内可执行的降本杠杆**。做预算前请用 Google Cloud Pricing Calculator 按 `asia-east1` 现价核算。

### 9.1 计费要素总览

| 服务 | 计费维度 | 本仓库的驱动因子 | 仓库内降本杠杆 |
| --- | --- | --- | --- |
| GKE 集群管理费 | 每集群每小时（区域集群按可用区数放大） | 单可用区集群 1 份 | 已用 zonal（[variables.tf](../../../infra/variables.tf) 注释明确"省一个控制面管理费与节点副本"） |
| GKE 节点（Compute Engine） | vCPU/内存/磁盘 按秒计费 | general 池（Spot）1–3 × e2-standard-2；clickhouse 池（按需）1–3 × n2-standard-4 | `general_spot=true`；ClickHouse 池非 Spot；min=1 dev |
| 持久盘 | GiB-月 + IOPS/吞吐（按磁盘类型） | 节点 boot 盘 50GB pd-balanced；ClickHouse/Keeper PVC 100Gi/10Gi（dev）或 500Gi×4 + 20Gi×3（prod） | 按 TTL 与实际日增量设 storage；`premium-rwo` 仅用于数据盘 |
| Cloud NAT | 每小时每 IP + 数据处理量 | 镜像拉取（Docker Hub）、非 Google 出站 | 镜像迁至 Artifact Registry 走 PGA，减少 NAT 流量；`log_config.enable=false` |
| Internal LoadBalancer | 转发规则按小时 | 1 条 ILB（8123/9000 同一 Service） | 集群内访问可改 `ClusterIP`（values 注释） |
| GCS | GiB-月（按存储类）+ 操作（A/B 类）+ 检索 | bronze 增长、Iceberg 数据/元数据、版本化旧版本、list/读频率 | 生命周期降冷（30/90 天）、temp 7 天删除、非当前版本保留 3、UBLA 无额外费用 |
| Pub/Sub | 吞吐（TiB 级阶梯）+ 保留时间 | 事件量、7 天保留（`604800s`） | 按需保留期（7 天是为重放设计，缩短可省少量） |
| Dataflow | worker vCPU-小时 + 内存 + 磁盘 + Streaming Engine（如启用） | 流式作业常驻 worker（`STREAM_MAX_WORKERS=2`、`n1-standard-2`、30GB） | 调整 max workers/机型；不兼容变更用 drain 后尽快重启（避免双作业并行） |
| Dataproc Serverless | DCU-小时 + 存储 | 每日全量扫描 24h 窗口 + 每周维护 | 控制 `lookback-hours`；维护按需频率；失败重试幂等但计费 |
| Secret Manager | 活跃版本数 + 访问操作（低量级） | 2 个 secret、少量版本 | 及时禁用/销毁旧版本 |
| Artifact Registry | 存储 GiB-月 + 下载 | 镜像数量与层大小 | 清理旧 tag、仅保留扫描通过的镜像 |
| Cloud Logging / Monitoring | 摄取量超出免费额度后按量；告警策略按条件数 | Dataflow/Dataproc/GKE 日志、GMP 指标基数 | 控制日志级别、避免高基数标签；NAT 日志关闭 |

### 9.2 成本驱动结构

```mermaid
flowchart TB
    BILL["月度账单"] --> CE["Compute / GKE"]
    BILL --> ST["Storage / GCS"]
    BILL --> AN["Analytics / Streaming"]
    BILL --> NW["Network"]
    BILL --> OB["Observability"]
    CE --> N1["GKE 集群管理费（1 份，zonal）"]
    CE --> N2["general 节点池（Spot，1–3 台）"]
    CE --> N3["clickhouse 节点池（非 Spot，1–3 台）"]
    CE --> N4["PVC：premium-rwo + boot 盘"]
    ST --> S1["bronze STANDARD → NEARLINE(30d) → COLDLINE(90d)"]
    ST --> S2["lakehouse/ Iceberg 数据 + metadata 旧版本（最多 3）"]
    ST --> S3["版本化旧版本 / 软删除窗口内对象"]
    AN --> A1["Dataflow 常驻 worker + Streaming Engine"]
    AN --> A2["Dataproc Serverless DCU（每日批 + 每周维护）"]
    NW --> W1["Cloud NAT 数据 + IP 小时"]
    NW --> W2["ILB 转发规则"]
    OB --> O1["日志摄取（GKE / Dataflow / Dataproc）"]
    OB --> O2["GMP 指标样本 + 告警"]
```

### 9.3 预算、告警与账单可见性

- 在 Billing 控制台为项目设置**月度预算**（例如目标月的 80% 与 100% 两档告警阈值），通知到邮箱/Pub/Sub（可进一步用 Cloud Function 自动打标签或停非生产资源）。
- 把账单导出到 BigQuery（Billing Export），按 label/项目/服务聚合，用于成本分摊（showback）与趋势分析。仓库给桶、topic、subscription、secret、AR 仓库、GKE 集群/节点打了 `labels = { app = "lakehouse" }`，但**没有 `env` / `team` / `cost-center` 标签**——这是成本归属的缺口，建议在 `variables.tf` 的 `labels` 默认值中加入 `env = var.environment` 与 `team`，并在 BigQuery 中按 label 聚合。注意不是所有资源都支持 label（IAM 绑定、告警策略等）。
- 预算告警不是硬限制：GCP 预算只通知不强制（除非配合程序化关闭）。核心控制仍在于 Terraform 变量（节点上限、存储、保留期）。

### 9.4 Right-sizing 与容量—成本权衡

- **ClickHouse 节点**：`n2-standard-4` 在 prod requests 下 1 节点 ≈ 1 server Pod（见 4.5），若真实负载 CPU 利用率长期 < 40%，可保持 4 节点但把 `server.resources.requests.cpu` 降到 1.5 或调低内存 request（需要实测），或在非生产用 `values.yaml` 单副本。
- **Keeper**：3 × 0.5 vCPU/1Gi 可打包在 1–2 个节点上，`topologySpread` 的 `ScheduleAnyway` 允许共享。
- **通用池**：`general_min_nodes=1` 即使无负载也会保留 1 台（autoscaler 不会缩到 0，这是 GKE node pool 默认行为之一（可设 min=0 但仓库默认 1）——若通用池长期空载，可评估 `general_min_nodes = 0` 或让系统负载与 ClickHouse 共用节点池（不推荐：破坏隔离）。
- **Dataflow**：`n1-standard-2` 是较老的机型；同 vCPU 下 `n2` 系列通常性价比更高，但需与 Beam 版本/区域可用性验证；Streaming Engine 把 shuffle 状态移出 worker，worker 数量可以更少但会单独计费——是否开启需要按吞吐与 backlog 实测。
- **GCS**：把 `temp/` 规则保持 7 天；对 `deadletter/events/` 建议增加保留规则（如 30 天后删除或转 Nearline），防止死信积压推高存储。
- **日志**：Dataflow worker 日志量大时可在作业参数中调整日志级别；Dataproc Serverless 日志集中在 driver，量级通常可控。

### 9.5 dev vs prod overlay 的成本差异

| 项 | dev 默认 | prod overlay + tfvars 建议 | 成本方向 |
| --- | --- | --- | --- |
| ClickHouse Server Pod | 1（1 shard × 1 replica，1 vCPU/4Gi） | 4（2×2，2 vCPU/8Gi） | 显著上升（≈4× 计算 + 500Gi×4 存储） |
| Keeper Pod | 1（200m/512Mi，10Gi） | 3（500m/1Gi，20Gi） | 上升 |
| ClickHouse 节点池 | min 1 / max 3 Spot=false | min ≥2~4 / max ≥4~6（按 requests） | 上升；`max_surge=1` 需额外 1 节点槽位 |
| 通用节点池 | Spot=true | `general_spot=false` | 上升（按需 vs Spot） |
| ILB 来源限制 / PDB / PodMonitoring | 关闭/无/关闭 | 开启 | 基本零增量（GMP 指标样本略有成本） |
| 删除保护 / 控制面白名单 | 无 / 0.0.0.0/0 | true / 办公网 IP | 零成本、合规必要 |

**结论**：非生产环境用默认 values + Spot + `make tf-destroy` 按需起停，是控制训练/演示成本的关键；生产主要成本集中在 ClickHouse 节点/存储、Dataflow 常驻 worker 与 GCS 存储。

### 9.6 销毁与清理策略

```bash
# 完整销毁（会交互确认；桶 force_destroy=false 会阻止删除非空桶）
make tf-destroy
# 若需彻底清理：先把桶数据导出/备份后人工清空桶（谨慎），再删除桶
gcloud storage rm --recursive gs://$BUCKET   # 破坏性操作，仅在确认数据可弃时执行
```

- 销毁前确认：`deletion_protection` 改回 `false`（prod）、Dataflow 作业已停止（`gcloud dataflow jobs cancel <ID>`）、Dataproc 无运行中 batch、Helm release 已卸载（`helm uninstall clickhouse -n lakehouse`）。注意 StatefulSet 的 PVC（`data-clickhouse-server-*`、`data-clickhouse-keeper-*`，由 `volumeClaimTemplates` 生成，**不带 Helm 标签**）不会随 `helm uninstall` 删除，需先 `kubectl -n lakehouse get pvc` 确认后执行 `kubectl -n lakehouse delete pvc --all` 才能释放持久盘计费——这是 GKE 上常见的"销毁后仍在计费"原因。
- GKE 删除集群时，节点上的 PD 需在集群销毁时一并删除（GKE 会处理），但 **StatefulSet 的 PVC 默认不随集群删除**（`persistentvolumeclaim` 保护）；故先 `helm uninstall` + 删 PVC，再 `make tf-destroy`。
- 保留快照/备份：销毁前对需要保留的 state（GCS 桶版本）与 Secret 版本做确认。

### 9.7 第 9 章自检

1. 为什么 `helm uninstall` 后仍可能产生 GKE 相关费用？（答：StatefulSet 的 PVC 默认保留，PD 继续计费；需显式删除 PVC。）
2. 把镜像从 Docker Hub 迁到 Artifact Registry 能省哪两项成本？（答：NAT 数据处理/出网成本与潜在的拉取延迟/失败重试成本；同时获得漏洞扫描与可选的 Binary Authorization。）
3. 为什么单可用区集群便宜？（答：一份控制面管理费（区域集群按可用区放大）、节点只有一份副本、无跨区流量。）

---

## 第 10 章 Cloud Workflows 与 Cloud Scheduler 平台用法

### 10.1 架构与 IAM 链

[orchestration.tf](../../../infra/orchestration.tf) 定义了三个资源：一个通用 Workflow（`lakehouse-<env>-spark-batch`，`service_account = lakehouse-orchestrator`，`source_contents = file("workflows/submit_batch.yaml")`，`deletion_protection = false`）与两个 Scheduler Job：

- `lakehouse-<env>-daily-batch`：`cron = "15 2 * * *"`，`time_zone = "Etc/UTC"`，参数为 `batch_workflow_args`（脚本 `pipelines/bronze_to_iceberg.py`，带 `--lookback-hours`）。
- `lakehouse-<env>-iceberg-maintenance`：`cron = "0 3 * * 0"`（每周日 UTC 03:00），参数为 `maintenance_workflow_args`（脚本 `pipelines/iceberg_maintenance.py`，带 `--retain-days`、`--retain-last-snapshots`）。

两者共用的 `locals` 非常重要：`catalog_warehouse = "bl://projects/<project>/catalogs/<catalog_id>"`、`batch_properties`（`spark.jars.packages` 拼接 `iceberg_spark_runtime` 与 `iceberg_gcp_bundle`、REST catalog 类型/URI/warehouse、`io-impl = GCSFileIO`、`x-goog-user-project` 头），任何一项写错批处理都会失败。

### 10.2 `submit_batch.yaml` 逐行走读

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

- **`params: [args]`**：Workflows 顶层参数名为 `args`；`gcloud workflows run ... --data='{...}'` 或 Scheduler HTTP body `{"argument": "<json字符串>"}` 最终都映射到 `args`。注意 Scheduler 的 `argument` 是**JSON 字符串**（`local.batch_workflow_args = jsonencode({...})`），而不是嵌套对象——这是 Cloud Scheduler → Workflows 调用 API 的格式要求（`argument` 字段为 string）。
- **Connectors**：`googleapis.dataproc.v1.projects.locations.batches.create` 是 Workflows 内置 Connector；`parent` 与 `body` 的字段名直接对应 REST API（camelCase）。使用 Connector 不需要手动管理 token，Workflows 用其服务账号（`lakehouse-orchestrator`）自动鉴权；该 SA 需要 `roles/dataproc.editor` 与对 `lakehouse-batch` 的 `actAs`。
- **异步操作轮询**：`batches.create` 返回长期运行 Operation（`operation.name`）；每 30s 调 `operations.get`，`switch` 判断 `default(op.done, false)`；未完成走 `wait`（`sys.sleep 30`）再回到 `poll_operation`。这是 Workflows 实现"长任务等待"的标准模式。
- **错误处理**：完成后进入 `check_error`；`default(op.error, null) != null` 时 `raise` 原始错误对象（Workflow 执行状态标为 FAILED，错误信息可在执行详情中查看）；否则返回成功消息。
- **演进提示**：轮询循环没有显式超时上限，如果 Dataproc Operation 长时间不 `done`（理论上不会，但极端情况），工作流会一直循环直到 Workflows 执行超时（默认 1 年，可配）；生产可加 `retry`/`maxRetries` 或计数变量。也可以使用 Workflows 的 `googleapis.dataproc.v1.projects.locations.operations.get` 配合 `retry` 块简化。

### 10.3 Cloud Scheduler HTTP 目标与 OAuth

```hcl
resource "google_cloud_scheduler_job" "daily_batch" {
  schedule  = var.batch_schedule          # 15 2 * * *
  time_zone = "Etc/UTC"
  http_target {
    http_method = "POST"
    uri = "https://workflowexecutions.googleapis.com/v1/projects/${var.project_id}/locations/${var.region}/workflows/${google_workflows_workflow.spark_batch.name}/executions"
    headers = { "Content-Type" = "application/json" }
    body = base64encode(jsonencode({ argument = local.batch_workflow_args }))
    oauth_token { service_account_email = google_service_account.scheduler.email }
  }
  retry_config {
    retry_count          = 1
    max_retry_duration   = "300s"
    min_backoff_duration = "30s"
    max_backoff_duration = "120s"
  }
}
```

- **为什么用 HTTP 目标而不是 Workflows 专用 target**：GCP 没有为 Scheduler 提供原生 Workflows target 类型，所以用 `http_target` 直接 POST 到 `workflowexecutions.googleapis.com/v1/.../executions`；`oauth_token` 指定 `lakehouse-scheduler` 作为调用身份，API 据此校验 `roles/workflows.invoker`。
- **`base64encode`**：Scheduler 的 `body` 字段要求 base64 编码的字符串。
- **重试**：`retry_count=1` 表示对失败的 HTTP 请求再重试 1 次；总重试时长上限 300s，退避 30s–120s。这只覆盖"Workflow 执行**创建请求**失败"（如 API 5xx/网络抖动），**不覆盖**工作流内部 Dataproc 失败——后者需要重新触发（`make batch-run` 幂等重跑）。
- **时区**：`Etc/UTC` 明确写死，避免跟随项目/环境默认时区造成偏移；`batch_schedule` 的 cron 也是 UTC。运维查看监控时注意换算（`15 2 * * *` UTC = 北京时间 10:15）。

### 10.4 编排执行时序与重试边界

```mermaid
sequenceDiagram
    autonumber
    participant S as Cloud Scheduler<br/>daily-batch
    participant W as Workflows<br/>spark-batch (orchestrator SA)
    participant D as Dataproc API
    participant B as Dataproc Serverless Batch<br/>(batch SA)
    participant G as GCS / BigLake

    S->>W: POST executions（OAuth=scheduler SA，body=base64(argument)）
    alt executions POST 失败（5xx/超时）
        S->>W: 重试 1 次（退避 30–120s，上限 300s）
    end
    W->>D: batches.create(pysparkBatch, runtimeConfig, environmentConfig)
    D-->>W: operation（未 done）
    loop 每 30s 直到 done
        W->>D: operations.get(name)
        D-->>W: op（done=false / true）
    end
    alt op.error != null
        W-->>S: 执行 FAILED（raise op.error）
    else 成功
        W-->>S: 执行 SUCCEEDED，返回 "Dataproc batch finished: ..."
    end
    D->>B: 调度执行
    B->>G: 读 bronze → MERGE INTO silver（或维护）
```

### 10.5 监控执行与排障

```bash
# 最近的执行（运维手册 §1）
gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" --limit=5
gcloud workflows executions describe <EXECUTION_ID> \
  --workflow=lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION"
# 手动触发（与 Scheduler 传入同样的 data；gcloud 会把 --data 作为 args 传入）
gcloud workflows run lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" \
  --project="$PROJECT_ID" --data='{"project_id":"...","region":"asia-east1",...}'
# 查看 Dataproc 批次与错误日志
gcloud dataproc batches list --region="$REGION" --limit=10
gcloud dataproc batches describe <BATCH_ID> --region="$REGION"
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50
```

| 症状 | 常见根因 | 处置 |
| --- | --- | --- |
| Scheduler 报 403 | `lakehouse-scheduler` 缺 `workflows.invoker`，或未对 orchestrator SA `actAs`，或 Terraform 执行者创建 job 时缺 `actAs` scheduler SA | 检查 `gcloud workflows executions list` 是否有记录；对照 iam.tf |
| Workflow 在 `submit_batch` 报 403 | orchestrator 缺 `dataproc.editor` 或对 batch SA 缺 `serviceAccountUser` | 对照 5.2 矩阵 |
| Workflow 在 `submit_batch` 报 400（`mainPythonFileUri` 不可读） | orchestrator 缺桶 `objectViewer`，或 `pipelines/` 下脚本未发布（未跑 `bootstrap`/`make publish-batch`） | 跑 `make publish-batch` 再触发 |
| Workflow FAILED，`op.error` 为 Spark 异常 | Iceberg jar 与 runtime 版本不匹配、BigLake 权限不足、REST catalog 未创建 | 查看 Dataproc batch driver 日志；核对 `dataproc_runtime_version` 与 `iceberg_spark_runtime`；确认 bootstrap 已执行 |
| Scheduler 没有触发 | job 被暂停（`state`）、cron 时区理解错误、`batch_schedule` 非 UTC | `gcloud scheduler jobs describe`、`gcloud scheduler jobs resume` |
| 重复执行导致数据重复 | 重试/手动重跑 | MERGE 幂等 + `source.ts >= target.ts` 条件；确认无并发同表写导致 commit 冲突 |

### 10.6 第 10 章自检

1. 为什么同一个 Workflow 可以被每日批处理与每周维护复用？（答：差异全部通过 `args` 注入——脚本 URI、`batch_args`；`batch_properties` 相同。）
2. `retry_config` 能重试 Dataproc 作业失败吗？（答：不能；它只重试 Scheduler 创建 Workflow 执行的 HTTP 请求。）
3. `argument` 字段为什么是字符串？（答：Workflows Executions API 的 `argument` 是 string（JSON 文本），所以 `jsonencode` 后再放进 `{ argument = ... }`，最后 base64 给 Scheduler body。）

---

## 第 11 章 专家主题

### 11.1 平台工程运营模型

平台团队的产品是"**内部开发者平台**"：Terraform 定义的基础设施、加固 Chart、CI 门禁、runbook 与告警是产品特性；数据/管道团队是内部客户。可落地的分工：

| 角色 | 负责 | 本仓库对应资产 |
| --- | --- | --- |
| 平台工程 | `infra/`、`charts/`、网络、IAM、集群升级、成本、可观测性底座 | 全部 `.tf`、`charts/clickhouse`、`ci.yml` |
| 数据工程 | `pipelines/`、`sql/`、数据契约、bootstrap 的代码发布 | `pipelines/streaming`、`pipelines/batch`、`sql/clickhouse` |
| SRE / 值班 | 告警响应、SLO、故障复盘、容量评审 | `docs/operations.md` §7 Playbook |
| 安全 | 供应链门禁、IAM 评审、合规（CMEK/VPC-SC/Binary Authorization） | `docs/security.md`、CI、AR |

**变更管理**：基础设施变更走 PR + `terraform plan` 评审；Chart 变更走 PR + `helm template` diff；生产 apply 执行者与被审阅者分离；有杀伤力的操作（销毁、IAM 扩大、删除桶）需要双人确认与变更窗口。

### 11.2 GitOps 与策略即代码

```mermaid
flowchart LR
    DEV["开发者 PR"] --> CI["CI 门禁<br/>单测 / pip-audit / fmt / validate / helm lint / images"]
    CI -->|"合并到 main"| GIT["Git 仓库 = 期望状态"]
    GIT --> CD["GitOps 控制器<br/>Argo CD / Config Sync（演进）"]
    CD -->|"sync Helm Chart + values-prod"| CH["GKE 集群：ClickHouse"]
    GIT --> TF["Terraform 流水线<br/>（使用 OIDC/Workload Identity Federation）"]
    TF -->|"plan → 人工批准 → apply"| GCP["GCP 基础设施"]
    GIT --> POL["策略即代码<br/>OPA/Gatekeeper、GKE Policy Controller、Org Policy"]
    POL -->|"admission deny / 审计"| CH
    POL -->|"合规检查（Conftest/OPA/Checkov/terraform validate）"| TF
```

- **GitOps**：把集群期望状态也放进 Git，由控制器（Argo CD 或 GKE Config Sync/Config Connector）持续同步并报告漂移。当前仓库仍是"人工 `make helm-install`"模式；迁移到 GitOps 时注意：**Helm release 的所有权必须唯一**（不要让本地 helm 与 Argo 同时管理同名 release）；Secret（`clickhouse-credentials`）不应进入 Git，可用 Secret Manager CSI 或 External Secrets Operator 同步。
- **策略即代码**：Gatekeeper/OPA 可在集群准入层强制（如禁止 `:latest`、禁止无 `securityContext` 的 Pod、禁止 hostPath）；GKE 的 Policy Controller 内置了 Pod Security Standards 策略库；Terraform 侧可用 Conftest/OPA、Checkov、tfsec 在 CI 中做静态策略检查；组织级用 Org Policy 做硬约束（禁止外部 IP、禁止 SA key）。
- **多集群/多环境 Git 结构**：`envs/dev`、`envs/prod` 各自 values 与 tfvars；通过 Kustomize/Helm overlay 复用。

### 11.3 多环境隔离的层级

| 隔离手段 | 隔离强度 | 成本/复杂度 | 何时采用 |
| --- | --- | --- | --- |
| 变量区分（当前 `environment=dev/prod`） | 弱：同项目共享项目级 IAM 配额与 API | 最低 | 教学、POC、单团队 |
| 每环境独立 GCP 项目 | 中强：IAM、配额、账单、API 全部隔离 | 低（Terraform 多目录/变量即可） | **推荐的生产起步** |
| 文件夹 + 组织策略 + 集中日志/账单 | 强：统一治理，项目级隔离 | 中 | 多团队/多业务线 |
| VPC-SC 服务边界 + 专用网络 | 很强：数据不能出边界 | 高：需要 Access Context Manager 与依赖分析 | 受监管数据 |
| 独立组织/结算账户 | 最强 | 最高 | 强合规/隔离要求 |

- 推选路径：先做到**每环境独立项目 + 独立 state 前缀 + 独立 tfvars**（代码仍共用仓库），再叠加文件夹、Org Policy（禁止 SA key、禁止外部 IP）、VPC-SC。共享的只有：Artifact Registry（可集中一个项目，跨项目授权 `artifactregistry.reader`）、Terraform state 桶（可用同一桶不同 prefix，或独立桶）。
- 注意跨项目引用的连锁变化：`biglake`、`pubsub`、`dataflow` 的 API 与 SA 都在各自项目；Dataflow 读取 Secret 需要跨项目 `secretAccessor` 或 Secret 复制到 Dataflow 项目；GCS 桶 IAM 支持跨项目成员（`member = serviceAccount:...` 天然支持）。

### 11.4 灾难恢复（DR）：RTO/RPO 与取舍

| 场景 | 影响 | 当前默认（单区 + 区域桶 + auto Secret）RPO/RTO | 强化方案 |
| --- | --- | --- | --- |
| 单 Pod/单节点故障 | 请求重试/副本接管 | RPO≈0（同步/最终一致），RTO 秒级~分钟 | 生产多副本已覆盖（2×2 + PDB） |
| 单可用区故障（`asia-east1-a`） | GKE 集群不可用；ClickHouse 不可查 | RPO≈0（GCS/Pub/Sub 区域级存活）；RTO 取决于重建集群时间（小时级） | 区域级 GKE（3 区控制面 + 节点多区）、GCS 双区域/多区域桶、跨区备份的 state、预置 IaC 以便快速重建 |
| ClickHouse 数据损坏 | 派生层不可用 | RPO 可接受（可从 bronze 重放）；RTO 小时级（重放全量） | PDB + 多副本 + 定期从 bronze 回灌演练 |
| GCS 数据误删/覆盖 | 事实源受损 | 版本化 + 软删除：RPO 秒级可恢复单对象；RTO 分钟级 | 保留策略、跨桶/跨区域副本（Storage Transfer）、CMEK 密钥备份 |
| Iceberg 元数据损坏 | 表不可用 | 快照保留 7 天/5 个 | 保留期调大、metadata 备份、catalog 导出 |
| 区域整体故障 | 全部不可用 | 依赖 GCS 区域服务与 Pub/Sub 多副本仍可用（需等待 GKE 区域恢复） | 多区域架构（不在当前范围）；DR runbook + 定期演练 |
| Terraform state 损坏 | 无法变更基础设施 | GCS 版本化恢复旧 generation | 独立 state 项目、桶级锁、备份到另一位置 |

**关键指标定义**：RPO = 可接受的数据丢失时间窗口（ClickHouse 可由 bronze 重建 → RPO 高容忍；GCS bronze → RPO 靠版本化接近 0）；RTO = 可接受的服务中断时长（实时查询可能要求分钟级，则必须多副本 + 区域级集群；若业务可接受小时级，单区可重建）。DR 的投入应与业务对 RTO/RPO 的要求匹配，并**定期演练**：备份存在 ≠ 可恢复。

### 11.5 集群升级策略

```mermaid
flowchart LR
    A["监控发布通道<br/>REGULAR 的新版本公告"] --> B["dev 环境观察升级<br/>维护窗口 18:00 UTC 内"]
    B --> C{"dev 验证通过？<br/>Pod Ready / 写入正常 / 探针 / 指标"}
    C -->|"是"| D["生产：确认维护窗口与排除项<br/>（关键业务日加 maintenance_exclusion）"]
    C -->|"否"| E["评估：暂停节点自动升级或回退通道<br/>（不自动回退控制面，需谨慎）"]
    D --> F["节点池 SURGE max_surge=1 max_unavailable=0<br/>逐台 cordon→drain→delete"]
    F --> G["PDB minAvailable=2 约束驱逐<br/>ClickHouse 逆序滚动"]
    G --> H["验证 system.replicas.is_readonly=0<br/>副本延迟、ILB 端到端查询"]
    H --> I["记录升级事件；必要时 helm rollback（仅应用层）"]
```

- **控制面升级**由发布通道驱动（`REGULAR`），不可回退；节点池可以**暂停自动升级**（`management.auto_upgrade=false`）临时冻结，但要记得恢复并安排窗口。
- **应用层升级与节点升级解耦**：`helm upgrade` 是应用镜像/配置变更，`gke.tf` 通道升级是 Kubernetes 版本与节点镜像变更；两者都要走维护窗口，避免叠加。
- **蓝绿升级（大版本）**：新建节点池（新机型/新镜像/新污点）→ 迁移工作负载（StatefulSet 迁移需评估存储与拓扑）→ 验证 → 删除旧池。对 ClickHouse 大版本升级，更稳妥的是先在 dev 用同 Chart/values 验证，再在生产用 `helm upgrade` + 观察复制。
- **升级前检查**：backup/快照、`kubectl get pdb`、节点配额（SURGE 需要额外 1 节点）、PodDisruptionBudget 是否允许、节点池 `max_nodes - current_nodes ≥ 1`。

### 11.6 事件响应与值班

1. **分级**：Sev1（实时查询完全不可用/数据丢失风险）→ 立即响应 + 状态页 + 指挥；Sev2（延迟超标、批处理失败但可重跑）→ 当班处理；Sev3（单任务失败、磁盘增长预警）→ 工作时间处理。
2. **首 5 分钟**：确认影响面（`kubectl -n lakehouse get pods`、`gcloud dataflow jobs list --status=active`、GCS 新对象是否增长）→ 止损（暂停上游、切只读、扩 worker）→ 通知。
3. **诊断工具**：告警内容里的 `documentation` 提示 → runbook 章节 → Cloud Logging 查询 → ClickHouse `system.*` 表 → GMP 指标看板。
4. **恢复行动清单**（示例，DLQ 告警）：查看 `deadletter/events/` → 抽样定位字段/格式问题 → 修复上游或解析规则 → 重发布 DLQ 消息回放 → 确认 DLQ 归零。**不要 ack 未知来源的 DLQ 消息**（docs/operations.md §7.1）。
5. **复盘**：无责复盘（时间线、根因、检测时间、缓解时间、改进项与负责人）；把改进项落到自动化（告警阈值、探针、runbook、CI 检查）。
6. **值班交接**：告警是否真实可执行、runbook 是否仍准确、静默与升级路径（PagerDuty escalation）是否配置。

### 11.7 平台 SLO 与治理

- 平台自身提供 4 类可度量承诺：**部署能力**（CI 时长、变更失败率、回滚时间）、**基础设施可用性**（控制面/ILB/告警管道）、**安全合规**（高危镜像拦截率、digest 覆盖率、SA key 数量 = 0）、**成本效率**（每百万事件成本、闲置资源占比）。数据服务 SLO（第 7 章）挂在平台承诺之上。
- **治理机制**：季度平台评审（SLO 达成、故障复盘、成本回顾、安全基线）；变更日历（冻结期）；例外审批（如临时关闭 deletion_protection）；文档随代码评审（`docs/` 与 `charts/` 同 PR）。
- **SLO 不要写死**：稳定期设宽（避免噪音），成熟后收紧；每个 SLO 必须有负责人、测量方式、告警链接与错误预算策略。

### 11.8 Showback / Chargeback

- **Showback**：展示每个团队/环境消耗多少成本，不实际收费。做法：给所有可打标签资源打 `env`、`team`、`cost-center`（当前仓库仅有 `app=lakehouse`，建议补全）；Billing Export → BigQuery 按 label 聚合 → Looker Studio 看板。
- **Chargeback**：按分摊结果内部结算。需要约定共享成本分摊规则（如每个环境固定分摊一部分平台成本、按事件量分摊 Dataflow、按存储 GiB 分摊 GCS）、保留期、异常峰值处理与争议流程。
- 平台工程的成本前置控制：在 Terraform 变量默认值中设合理上限（`general_max_nodes=3`、`clickhouse_max_nodes=3`、`stream_backlog_alert_threshold` 等），并在 PR 评审中要求写清"成本影响"。

### 11.9 Terraform 规模化

| 挑战 | 方案 |
| --- | --- |
| 状态爆炸/影响面大 | 按爆炸半径拆分 root module（网络、GKE、存储、IAM、可观测性各一 state），通过 remote state 输出引用 |
| 多环境 | `envs/<env>` 目录 + 共享 `modules/`；或 Terragrunt（DRY 配置、自动生成 backend）；**不推荐多用 workspaces**（同一配置同后端不同 state，环境差异难表达、误切风险） |
| 团队协作与审批 | PR 中 `terraform plan` 评论（atlantis/GitHub Actions）；plan 产物保存为 artifact，apply 只接受已审阅 plan |
| Provider 升级 | lock 文件 + dev 先行 + CI validate；避免跨大版本 jump |
| 漂移 | 定时 `terraform plan` 告警；重要资源开启 `lifecycle { ignore_changes }` 需谨慎并注释原因 |
| 密钥/凭据 | CI 使用 Workload Identity Federation（OIDC）而非 SA JSON key；`TF_VAR_` 敏感变量从 Secret 注入 |
| 导入存量资源 | `terraform import` + `moved`/`import` 块（Terraform 1.5+ 支持 plan 时 `import` 块）；导入后用 plan 对齐 |
| 模块发布 | 内部 registry（GCS 可作 provider mirror / 模块源）；模块版本 SemVer 化 |
| 性能 | 减少不必要的 `depends_on`、用 `for_each` 并行创建、拆分过大的资源计数；注意 `google_project_service` 等待所有 API 的串行化影响 |

- **本仓库落地建议**：第一步把 `infra/` 按 `envs/dev`、`envs/prod` 复制目录（代码仍可共用 provision 脚本），第二步抽 `modules/{network,gke,storage,iam,orchestration,monitoring}`，每模块以 `outputs` 暴露 ID/名称，esi root 只做编排与 state 管理。

### 11.10 第 11 章自检

1. 同一项目内用变量区分 dev/prod 的主要风险？（答：项目级 IAM、配额、API 共享，dev 凭据可以影响 prod 资源；应至少拆项目。）
2. 为什么 ClickHouse 的 RPO 容忍度比 GCS 高？（答：ClickHouse 是派生层，可由 bronze 重放重建；GCS 是事实源。）
3. GitOps 迁移时 Helm 最大的坑？（答：多个控制器/本地 helm 同时管理同一 release 造成所有权冲突与漂移；需单一所有者。）

---

## 第 12 章 实验手册

> 所有实验在仓库根目录、已导出第 1 章环境变量、已 `gcloud auth login` 与 `gcloud auth application-default login` 的 Bash 环境执行（Windows 用户请在 Git Bash / WSL 或 Cloud Shell 中执行）。每个实验给出**目标 → 命令 → 预期观察 → 思考题**。

### Lab 1：Terraform 初始化、计划、应用与输出

**目标**：走通 `make tf-init / tf-plan / tf-apply`，读懂 plan 与 outputs。

```bash
make tf-init
terraform -chdir=infra validate
make tf-plan
make tf-apply
terraform -chdir=infra output
```

**预期观察**：`validate` 输出 `Success! The configuration is valid.`；首次 `plan` 末尾为 `Plan: ... to add, 0 to change, 0 to destroy.`（约 60 个资源：15 个 `google_project_service`、4 个网络资源、3 个 GKE 资源、4 个 Pub/Sub、4 个存储/仓库/Secret、6 个 SA、20 个 IAM 绑定、3 个编排、2 个告警）；`apply` 首次约 8–12 分钟（GKE 集群创建最久）；`output` 中出现 `bucket_name`、`cluster_name`、`get_credentials_command`、`stream_subscription`、`workflow_name`、`artifact_registry_repository` 等 17 个输出。再次 `make tf-plan` 应为 `No changes.`。

**思考题**：为什么第二次 plan 显示无变更？（答：state 已记录所有资源，无漂移。）若此时在 Console 手工给项目加一个 IAM 绑定，plan 会不会发现？（答：不会——`google_project_iam_member` 只管理自己声明的绑定，不做全量对账；需用 `gcloud projects get-iam-policy` 或配置审计发现。）

### Lab 2：获取凭据并检查集群网络态势

**目标**：验证私有节点、污点、Dataplane V2、发布通道、控制面白名单。

```bash
make kubeconfig
kubectl config current-context
kubectl get nodes -o wide
kubectl get nodes -l workload=clickhouse -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.taints}{"\n"}{end}'
gcloud compute instances list --filter="labels.app=lakehouse" --format="table(name,zone.basename(),machineType.basename(),status)"
gcloud container clusters describe lakehouse --zone "$ZONE" --project "$PROJECT_ID" \
  --format="yaml(privateClusterConfig,masterAuthorizedNetworksConfig,releaseChannel,maintenancePolicy)"
```

**预期观察**：`kubectl get nodes -o wide` 的 `EXTERNAL-IP` 列全部为 `<none>`；general 池节点标签无 `workload`，clickhouse 池节点 `workload=clickhouse` 且有污点 `workload=clickhouse:NoSchedule`；`gcloud compute instances list` 能看到两类机型 `e2-standard-2` 与 `n2-standard-4`（对 general 节点执行 `gcloud compute instances describe <name> --zone "$ZONE" --format="value(scheduling.provisioningModel)"` 预期 `SPOT`，clickhouse 节点为 `STANDARD`）；`describe` 输出中 `enablePrivateNodes: true`、`enablePrivateEndpoint: false`、`masterIpv4CidrBlock: 172.16.0.0/28`、`releaseChannel.channel: regular`、`masterAuthorizedNetworksConfig.cidrBlocks` 为 `0.0.0.0/0`（dev，生产需收紧）。

**思考题**：general 池在 dev 下没有业务 Pod，节点却存在，为什么？（答：`general_min_nodes=1`，自动伸缩不会缩到 0。）

### Lab 3：bootstrap、Secret 同步与 dev 环境 Helm 安装

**目标**：完成一次性初始化并部署单副本 ClickHouse。

```bash
make bootstrap
make secrets
kubectl -n lakehouse get secret clickhouse-credentials -o jsonpath='{.data}' | head -c 200; echo
make helm-install
kubectl -n lakehouse get pods,pvc,svc,networkpolicy -o wide
kubectl -n lakehouse get svc clickhouse -o jsonpath='{.status.loadBalancer.ingress[0].ip}'; echo
make ddl
```

**预期观察**：`bootstrap` 四步输出（catalog 创建/已存在；两个 secret 生成新版本；发布两个 `.py`）；`secrets` 创建 `clickhouse-credentials`，其 `data` 有 `password` 与 `reader_password` 两个 base64 键；`helm-install` 等待后 `helm status clickhouse -n lakehouse` 为 `deployed`；`kubectl get pods` 显示 `clickhouse-keeper-0` 与 `clickhouse-server-0` 均 `1/1 Running`，且 `NODE` 列都是 `gke-lakehouse-clickhouse-...`（nodeSelector/toleration 生效）；`kubectl get pvc` 显示 `data-clickhouse-keeper-0`、`data-clickhouse-server-0` 均 `Bound`；`kubectl get svc clickhouse` 的 `EXTERNAL-IP` 列是一个 `10.x.x.x` 内部地址（不是公网 IP）；`kubectl get networkpolicy` 列出 `clickhouse-server` 与 `clickhouse-keeper`；此阶段 `kubectl -n lakehouse get pdb` 与 `get podmonitoring` 均无资源（dev 未启用）；`make ddl` 后：
`kubectl -n lakehouse exec clickhouse-server-0 -- clickhouse-client --user lakehouse --password "$(gcloud secrets versions access latest --secret lakehouse-dev-clickhouse-password --project $PROJECT_ID)" --query "SHOW TABLES FROM lakehouse"` 应列出 `events`、`events_local`。

**思考题**：为什么默认 dev 下 Keeper 也调度到了 clickhouse 节点池？（答：Chart 的 `nodeSelector` 与 `tolerations` 是顶层全局值，同时作用于 keeper 与 server 模板。）

### Lab 4：镜像供应链门禁（check / pin / REQUIRE_DIGEST / 拒绝 latest）

**目标**：亲手跑通 `check-images.py` 的两种模式与 `pin-images.py`。

```bash
python scripts/check-images.py charts/clickhouse/values.yaml; echo "exit=$?"
REQUIRE_DIGEST=1 python scripts/check-images.py charts/clickhouse/values.yaml; echo "exit=$?"
make pin-images
git diff -- charts/clickhouse/values.yaml | head -20
REQUIRE_DIGEST=1 python scripts/check-images.py charts/clickhouse/values.yaml; echo "exit=$?"
cp charts/clickhouse/values.yaml /tmp/values-latest.yaml
sed -i 's/tag: "26.3"/tag: "latest"/' /tmp/values-latest.yaml
python scripts/check-images.py /tmp/values-latest.yaml; echo "exit=$?"
git checkout -- charts/clickhouse/values.yaml   # 实验结束后还原，避免覆盖已提交的 digest
```

**预期观察**：首次默认模式打印两条 `WARN clickhouse/clickhouse-server:26.3 has no digest pinned (run: make pin-images)`（以及 keeper 的对应行）后输出 `image checks passed`，`exit=0`；`REQUIRE_DIGEST=1` 把同样内容打印为 `ERROR ...` 并 `exit=1`；`make pin-images` 需要外网，输出 `pinned clickhouse/clickhouse-server:26.3 -> sha256:...`、`pinned clickhouse/clickhouse-keeper:26.3 -> sha256:...`、`2 digest(s) updated in charts/clickhouse/values.yaml`；之后严格模式输出 `image checks passed` 且 `exit=0`；`/tmp/values-latest.yaml` 输出 `ERROR clickhouse/clickhouse-server: tag must be an explicit version, got 'latest'` 且 `exit=1`。（若处于离线环境，`make pin-images` 会抛网络异常，可跳过中间三步，直接验证 `:latest` 拒绝与被拒绝的 `REQUIRE_DIGEST=1` 退出码。）

**思考题**：`pin-images.py` 如何保证"写回的 digest 就是扫描的那个"？（答：digest 是 manifest 内容的 sha256，内容寻址；镜像扫描针对同一 digest，推送/拉取都会校验内容一致性。）

### Lab 5：Helm prod overlay 渲染、升级与回滚

**目标**：验证 overlay 差异、release 历史与回滚流程。

```bash
helm template clickhouse charts/clickhouse -f charts/clickhouse/values-prod.yaml > /tmp/prod.yaml
grep -E "^(kind:|  name:)" /tmp/prod.yaml
grep -n "replicas:" /tmp/prod.yaml
grep -n -A3 "kind: PodDisruptionBudget" /tmp/prod.yaml
grep -n -B2 -A2 "load-balancer-type" /tmp/prod.yaml
# 触发一次真实的 revision 变更并回滚（dev 集群即可）
helm history clickhouse -n lakehouse
helm upgrade clickhouse charts/clickhouse -n lakehouse --wait --timeout 10m \
  --set podAnnotations.exercise=rollback-demo \
  --set serviceAccount.gcpServiceAccount=lakehouse-clickhouse@${PROJECT_ID}.iam.gserviceaccount.com
helm history clickhouse -n lakehouse
helm rollback clickhouse -n lakehouse --wait
helm status clickhouse -n lakehouse
```

**预期观察**：`/tmp/prod.yaml` 渲染出 13 个对象（dev 为 11 个）：多出 `PodDisruptionBudget`（`minAvailable: 2`）与 `PodMonitoring`（port 9363、path `/metrics`、interval 30s、timeout 10s）；`replicas:` 行为 `4`（server）与 `3`（keeper）；ILB 注解 `networking.gke.io/load-balancer-type: Internal` 存在；`service.loadBalancerSourceRanges` 渲染为 `10.0.0.0/8`；`helm history` 升级后出现 revision 2（description `Upgrade complete`），`rollback` 后出现 revision 3（`Rollback to 1`），Pod 注解恢复。若在集群上已按 `clickhouse_min_nodes` 扩容并确认资源足够，可实际执行 `make helm-install VALUES_FILE=charts/clickhouse/values-prod.yaml`，然后 `kubectl -n lakehouse get pods -l app.kubernetes.io/component=server` 应看到 4 个 server Pod 与 3 个 Keeper。

**思考题**：为什么回滚不会删除 PVC？（答：PVC 由 StatefulSet 的 `volumeClaimTemplates` 创建，Helm 不管理其生命周期；回滚只回滚模板对象。）

### Lab 6：安全态势检查（securityContext / NetworkPolicy / PDB / PodMonitoring / 默认用户）

```bash
kubectl -n lakehouse get pod clickhouse-server-0 -o jsonpath='{.spec.securityContext}{"\n"}{.spec.containers[0].securityContext}{"\n"}'
kubectl -n lakehouse get pod clickhouse-keeper-0 -o jsonpath='automountToken={.spec.automountServiceAccountToken}{"\n"}'
kubectl -n lakehouse get networkpolicy clickhouse-server -o yaml | sed -n '1,60p'
kubectl -n lakehouse get podmonitoring   # prod overlay 安装后应有 clickhouse-server
kubectl -n lakehouse get pdb             # prod overlay 安装后应有 clickhouse-server
# 默认用户拒绝远程访问（在 server Pod 内以非本机地址测试会失败；本机回环可连）
kubectl -n lakehouse exec clickhouse-server-0 -- bash -c \
  'clickhouse-client --host 127.0.0.1 --user default --query "SELECT 1"'
```

**预期观察**：Pod securityContext 含 `runAsNonRoot: true`、`runAsUser: 101`、`runAsGroup: 101`、`fsGroup: 101`、`seccompProfile.type: RuntimeDefault`；容器 securityContext 含 `allowPrivilegeEscalation: false`、`readOnlyRootFilesystem: true`、`capabilities.drop: ["ALL"]`；keeper 的 `automountToken=false`；NetworkPolicy 中可见两条 ingress 规则（同 release podSelector + ipBlock `10.0.0.0/8`）以及 Keeper 仅 podSelector。**额外洞察**：由于 `10.0.0.0/8` 包含 Pod 网段 `10.20.0.0/16`，从其他 namespace 的 Pod 也能命中 server 的 ipBlock 规则（见 3.4 的边界提示）；但 8123/9000 仍需账号密码，且 Keeper 端口对非同 release Pod 关闭。

### Lab 7：Workload Identity 端到端验证

```bash
kubectl -n lakehouse get sa clickhouse -o jsonpath='{.metadata.annotations.iam\.gke\.io/gcp-service-account}{"\n"}'
kubectl -n lakehouse exec clickhouse-server-0 -- bash -c \
  'curl -s -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email; echo'
# 可选：获取 token 并调用只读 API（验证 GSA 的 storage.objectViewer 权限）
kubectl -n lakehouse exec clickhouse-server-0 -- bash -c \
  'TOKEN=$(curl -s -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token | sed -E "s/.*\"access_token\":\"([^\"]+)\".*/\1/"); curl -s -H "Authorization: Bearer $TOKEN" "https://storage.googleapis.com/storage/v1/b/${BUCKET}/o?maxResults=1" | head -c 300; echo'
gcloud iam service-accounts get-iam-policy "lakehouse-clickhouse@${PROJECT_ID}.iam.gserviceaccount.com" --format=json
```

**预期观察**：第一条输出 `lakehouse-clickhouse@<PROJECT_ID>.iam.gserviceaccount.com`（若为空，说明 `--set serviceAccount.gcpServiceAccount` 没传或 KSA 名不对）；第二条与第一条相同（metadata server 返回映射后的 GSA 邮箱）；第三条返回 GCS 对象列表 JSON 的前 300 字符（说明 GSA 的 `storage.objectViewer` 生效；若返回 403 则检查桶级绑定）。若镜像内没有 `curl`，改用：
`kubectl -n lakehouse run wi-check --rm -it --restart=Never --image=curlimages/curl --overrides='{"spec":{"serviceAccountName":"clickhouse"}}' -- curl -s -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email`
（该 Pod 需要能从 Docker Hub 拉镜像，即 Cloud NAT 可用。）

**思考题**：如果把 KSA 名改成 `clickhouse-prod` 而不改 Terraform，会发生什么？（答：绑定成员仍是 `lakehouse/clickhouse`，新 KSA 换不到 GSA token → 403；必须同步修改 `iam.tf` 的绑定成员或保持 KSA 名为 `clickhouse`。）

### Lab 8：可观测性——日志、告警、指标与编排执行

```bash
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse" AND resource.labels.container_name="clickhouse"' \
  --project="$PROJECT_ID" --limit=5 --format="table(timestamp,severity,textPayload)"
kubectl -n lakehouse exec clickhouse-server-0 -- bash -c \
  'curl -s localhost:9363/metrics | grep -E "^# TYPE ClickHouse(Metrics_Query|ProfileEvents_FailedInsertQuery|AsyncMetrics_ReplicasMaxAbsoluteDelay)"'
gcloud alpha monitoring policies list --project="$PROJECT_ID" --format="table(displayName,enabled)"
make smoke
make batch-run
sleep 60
gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" --limit=3
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --project="$PROJECT_ID" --limit=5
```

**预期观察**：Logging 返回 ClickHouse 容器日志（`timestamp`、`severity`、`textPayload`/`jsonPayload`）；`curl` 输出三行 `# TYPE ... gauge/counter` 指标声明，证明 9363 端口在 Pod 内可达（dev 无 PodMonitoring，云端暂查不到这些指标样本）；`gcloud alpha monitoring policies list` 显示两条 `lakehouse-dev: ...` 策略且 `enabled` 为 `True`；`make smoke` 发布一条测试事件（若未部署 Dataflow，消息会留在订阅里，5 分钟后 backlog 可能触发告警——正好可以观察告警在无通知渠道时"静默"的行为）；`make batch-run` 产生一次 Workflow 执行（需要 `bootstrap` 已发布脚本，并等待 Dataproc 完成，执行状态可从 `RUNNING` 到 `SUCCEEDED`）。Cloud Console → Monitoring → Metrics Explorer 中搜索 `ClickHouse` 可看到 prod 环境下 GMP 抓取的指标（资源类型 `prometheus_target`）。

### Lab 9：成本盘点与清理

```bash
gcloud compute instances list --filter="labels.app=lakehouse" --format="table(name,zone.basename(),machineType.basename(),status)"
gcloud storage du -s gs://$BUCKET
gcloud storage ls gs://$BUCKET
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud secrets versions list lakehouse-${ENVIRONMENT}-clickhouse-password --project="$PROJECT_ID"
gcloud billing accounts list
# 清理演练（确认无需保留数据后执行）
helm uninstall clickhouse -n lakehouse
kubectl -n lakehouse get pvc
kubectl -n lakehouse delete pvc --all
make tf-destroy   # prod tfvars 需先把 deletion_protection 改为 false 并 apply；非空桶会阻止 destroy
```

**预期观察**：实例列表只显示带 `app=lakehouse` 标签的 GKE 节点（general 为 e2-standard-2、clickhouse 为 n2-standard-4）；`gcloud storage du -s` 给出桶总字节数（新环境接近 0）；`gcloud storage ls` 列出 `pipelines/`、`lakehouse/`、`temp/` 等前缀（若已跑过 smoke/stream）；`helm uninstall` 后 `get pvc` 仍显示 `data-clickhouse-*`（Bound），`delete pvc --all` 后才释放；`make tf-destroy` 在桶非空时报错（这是 `force_destroy=false` 的保护），确认数据可弃后手动清空再 destroy，或保留桶仅销毁计算资源。最后到 Billing → 预算确认没有遗留费用增长。

---

## 第 13 章 自测题与答案

**A. 架构与网络（第 1、3 章）**

1. **Q**：为什么 ClickHouse 服务必须使用 GKE Internal LoadBalancer？ **A**：Dataflow worker 在 GKE 集群外但同 VPC，需要 VPC 内可路由的地址；ILB 提供私有 VIP，且不暴露公网。
2. **Q**：`network.tf` 里 `auto_create_subnetworks = false` 的意义？ **A**：禁用手动子网自动创建，全部子网/二级网段由代码显式定义，避免网段冲突与漂移。
3. **Q**：GKE 私有节点怎么拉取 Artifact Registry 镜像？ **A**：子网 `private_ip_google_access = true` 提供 Google API 路由；节点 SA `lakehouse-nodes` 有 `artifactregistry.reader`。
4. **Q**：Pod 网段与 Service 网段各多少？ **A**：`10.20.0.0/16`（pods）、`10.21.0.0/20`（services）；控制面私有段 `172.16.0.0/28`。
5. **Q**：`datapath_provider = "ADVANCED_DATAPATH"` 是什么？ **A**：GKE Dataplane V2（eBPF/Cilium 数据面），原生执行 NetworkPolicy、替代 kube-proxy 路径。
6. **Q**：生产为什么必须改 `master_authorized_cidrs`？ **A**：默认 `0.0.0.0/0` 允许公网任意源访问控制面 API 端点（虽有 IAM/认证，但暴露面过大）；应收敛到办公网/VPN 出口 IP。

**B. Terraform（第 2 章）**

7. **Q**：`for_each` 相比 `count` 的优点？ **A**：资源以键标识，增删元素不影响其他元素地址，避免重建。
8. **Q**：`depends_on = [google_project_service.apis]` 的作用？ **A**：确保 API 启用后再创建资源，避免首次 apply 的 "API not enabled" 失败。
9. **Q**：GCS 远端 state 的锁如何实现？ **A**：桶内 `.tflock` 对象；并发 apply 时第二方报 lock 错误。
10. **Q**：为什么仓库不在 Terraform 中生成密码？ **A**：密码会进入 state；改由 `bootstrap.sh` 写入 Secret Manager 版本，state 只保存 secret 容器与 ID。
11. **Q**：`enable_binary_authorization` 默认 false 的原因？ **A**：需要先配置 Attestor/策略/证明；未配置时强制校验会拒绝所有 Pod 创建。

**C. Kubernetes 与 Helm（第 4 章）**

12. **Q**：StatefulSet `podManagementPolicy: Parallel` 影响什么？ **A**：只影响 Pod 创建/删除顺序（并行），不影响 RollingUpdate 的逆序逐个更新；让 Keeper 快速形成 Quorum。
13. **Q**：`checksum/config` 注解的作用？ **A**：ConfigMap 渲染结果哈希变化时 Pod 模板变化，触发滚动重启。
14. **Q**：`readOnlyRootFilesystem: true` 需要哪些可写卷？ **A**：`data`（PVC）、`logs`、`run`、`tmp`（emptyDir）；配置以只读 `subPath` 挂载。
15. **Q**：`reader` 账号与 `lakehouse` 账号的差别？ **A**：`lakehouse` 用 `default` profile（读写/DDL），`reader` 用 `readonly=1` profile；密码分别来自 Secret 的两个键。
16. **Q**：prod overlay 的 `minAvailable: 2` 在 4 个 server Pod 下允许什么？ **A**：允许最多同时自愿驱逐 2 个 Pod，保证每 shard 至少一个副本；结合节点逐台 drain 与拓扑打散控制实际风险。
17. **Q**：`terminationGracePeriodSeconds` server 180s / keeper 60s 的意义？ **A**：给 ClickHouse 足够时间收尾与注销 Keeper 会话；过短会被 SIGKILL 导致副本修复。

**D. IAM / WI / Secret（第 5 章）**

18. **Q**：Workload Identity 三个必要条件？ **A**：集群 `workload_identity_config.workload_pool`；节点池 `workload_metadata_config.mode = GKE_METADATA`；GSA 上的 `roles/iam.workloadIdentityUser` 绑定到 `<project>.svc.id.goog[ns/ksa]` + KSA 注解。
19. **Q**：为什么 `lakehouse-streaming` 读不到 reader 密码？ **A**：Secret 级绑定只授予写入账号 Secret 的 `secretmanager.secretAccessor`，未授予 reader Secret。
20. **Q**：orchestrator SA 需要哪两类权限才能运行 Dataproc batch？ **A**：`roles/dataproc.editor`（提交）与对 `lakehouse-batch` 的 `iam.serviceAccountUser`（以 batch SA 执行）。
21. **Q**：轮换密码后为什么必须重启 StatefulSet 与 Dataflow？ **A**：ClickHouse 通过环境变量读取密码（启动时注入，需重启生效）；Dataflow worker 启动时从 Secret Manager 读取密码。

**E. GCS / 可观测性 / 供应链 / 成本 / 编排（第 6–10 章）**

22. **Q**：`force_destroy = false` 在 destroy 时的行为？ **A**：非空桶删除失败并报错，保护数据；需人工清空后再销毁。
23. **Q**：四条生命周期规则分别是什么？ **A**：bronze 30 天转 Nearline；bronze 90 天转 Coldline；temp 7 天删除；非当前版本超过 3 个删除最旧的。
24. **Q**：PodMonitoring 存在但 Cloud Monitoring 查不到指标，常见原因？ **A**：集群未启用 `managed_prometheus`/Managed Collection；PodMonitoring selector 不匹配；容器未在 9363 暴露指标；抓取超时（10s）或网络策略拦截。
25. **Q**：`REQUIRE_DIGEST=1` 与默认模式差异？ **A**：默认 digest 为空只 WARN；严格模式 digest 为空直接 ERROR exit 1；两者都拒绝空 tag 与 `latest`。
26. **Q**：Scheduler 的 `retry_config` 重试什么？ **A**：只重试对 Workflows Executions API 的 HTTP POST（重试 1 次，退避 30–120s，总上限 300s），不重试 Dataproc 作业失败。
27. **Q**：为什么 Scheduler 的 body 要 `base64encode`？ **A**：Cloud Scheduler HTTP body 字段要求 base64 编码字符串。
28. **Q**：减少 NAT 成本的直接手段？ **A**：镜像迁到 Artifact Registry 走 Private Google Access；关闭不必要的出网；保持 NAT 日志关闭（`enable = false`）。

**F. 专家（第 11 章）**

29. **Q**：为什么说"变量区分环境 ≠ 隔离"？ **A**：同项目共享项目级 IAM、配额、API 与部分账单视角；推荐每环境独立项目。
30. **Q**：ClickHouse 的 RTO/RPO 为什么可以比 GCS 宽松？ **A**：ClickHouse 是派生层，可从 bronze 重放重建；GCS 是事实源，靠版本化/软删除保 RPO。

---

## 第 14 章 速查表

**Makefile（仓库命令）**：`make tf-init` · `make tf-plan` · `make tf-apply` · `make tf-destroy` · `make bootstrap` · `make kubeconfig` · `make secrets` · `make pin-images` · `make helm-install [VALUES_FILE=charts/clickhouse/values-prod.yaml]` · `make ddl` · `make publish-batch` · `make stream-deploy` / `make stream-update` · `make batch-run` / `make maintenance-run` · `make smoke` · `make test` · `make lint` · `make cve`

**gcloud**

```bash
# GKE
gcloud container clusters get-credentials lakehouse --zone $ZONE --project $PROJECT_ID
gcloud container clusters describe lakehouse --zone $ZONE --project $PROJECT_ID
gcloud container node-pools list --cluster lakehouse --zone $ZONE
# IAM
gcloud projects get-iam-policy $PROJECT_ID --format=json | jq '.bindings[] | select(.members[]? | contains("lakehouse-"))'
gcloud iam service-accounts get-iam-policy lakehouse-clickhouse@$PROJECT_ID.iam.gserviceaccount.com
gcloud iam service-accounts keys list --iam-account=lakehouse-nodes@$PROJECT_ID.iam.gserviceaccount.com --managed-by=user
# Secret Manager
gcloud secrets versions add lakehouse-dev-clickhouse-password --data-file=-
gcloud secrets versions access latest --secret lakehouse-dev-clickhouse-password --project $PROJECT_ID
gcloud secrets versions disable <VERSION> --secret lakehouse-dev-clickhouse-password
# GCS
gcloud storage ls --versions gs://$BUCKET/bronze/events/ | head
gcloud storage cp "gs://$BUCKET/<obj>#<generation>" gs://$BUCKET/<obj>
gcloud storage du -s gs://$BUCKET
# Pub/Sub / Dataflow / Dataproc / Workflows
gcloud pubsub topics publish lakehouse-dev-events-raw --message='{"event_id":"1","event_type":"test","ts":1734652800123}'
gcloud pubsub subscriptions pull lakehouse-dev-events-dlq-sub --limit=20 --auto-ack
gcloud dataflow jobs list --region=$REGION --status=active
gcloud dataflow jobs drain <JOB_ID> --region=$REGION
gcloud dataproc batches list --region=$REGION --limit=10
gcloud workflows run lakehouse-dev-spark-batch --location=$REGION --data='{...}'
gcloud workflows executions list lakehouse-dev-spark-batch --location=$REGION --limit=5
# 日志 / 告警 / 镜像
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse"' --limit=50
gcloud alpha monitoring policies list --project=$PROJECT_ID
gcloud artifacts docker images scan ${REPO}/clickhouse-server:26.3 --location=$REGION --format=json
gcloud artifacts docker images list ${REPO} --include-tags
```

**kubectl**

```bash
kubectl -n lakehouse get pods,pvc,svc,networkpolicy,pdb,podmonitoring -o wide
kubectl -n lakehouse logs clickhouse-server-0 -c clickhouse --tail=200
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client --user lakehouse --password "$PW" --query "SELECT 1"
kubectl -n lakehouse describe pod clickhouse-server-0
kubectl -n lakehouse rollout status statefulset/clickhouse-server
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse get events --sort-by=.lastTimestamp | tail -20
kubectl -n lakehouse top pods
```

**terraform**

```bash
terraform -chdir=infra init | init -migrate-state | init -upgrade
terraform -chdir=infra fmt -recursive
terraform -chdir=infra validate
terraform -chdir=infra plan -var="project_id=..." -out=tfplan
terraform -chdir=infra apply tfplan
terraform -chdir=infra output [-json]
terraform -chdir=infra state list
terraform -chdir=infra import <addr> <id>
```

**helm**

```bash
helm lint charts/clickhouse [-f charts/clickhouse/values-prod.yaml]
helm template clickhouse charts/clickhouse [-f charts/clickhouse/values-prod.yaml]
helm upgrade --install clickhouse charts/clickhouse -n lakehouse --wait --timeout 15m -f charts/clickhouse/values-prod.yaml
helm history clickhouse -n lakehouse
helm rollback clickhouse [REVISION] -n lakehouse --wait
helm get manifest clickhouse -n lakehouse
helm get values clickhouse -n lakehouse
helm status clickhouse -n lakehouse
helm uninstall clickhouse -n lakehouse
```

---

## 第 15 章 术语表

| 术语 | 英文 | 释义 |
| --- | --- | --- |
| 别名 IP / VPC 原生 | VPC-native / alias IP | Pod 与 Service 直接从子网二级网段分配 IP，VPC 原生路由可达 |
| 第二网段 | secondary IP range | 子网上用于 Pods 或 Services 的附加 CIDR |
| 私有 Google 访问 | Private Google Access (PGA) | 无公网 IP 的实例访问 Google API 的内部路由能力 |
| Cloud NAT | Cloud NAT | 为无公网 IP 的 VM 提供出网 SNAT 的托管服务 |
| 控制面授权网络 | Master Authorized Networks | 限制可访问 GKE 控制面 API 端点的来源 CIDR |
| 数据面 V2 | GKE Dataplane V2 | 基于 Cilium/eBPF 的网络数据面，原生执行 NetworkPolicy |
| 发布通道 | Release Channel | GKE 控制面/节点自动升级节奏（RAPID/REGULAR/STABLE） |
| 维护窗口 | Maintenance Window | 自动升级/修复只允许发生的时间段 |
| Shied VM | Shielded VM | Secure Boot + vTPM + Integrity Monitoring 的强化虚拟机 |
| 污点/容忍 | Taint / Toleration | 节点排斥不匹配 Pod 的调度机制 |
| 突发可抢占实例 | Spot VM | 价格低、可被回收的实例 |
| 中断预算 | PodDisruptionBudget (PDB) | 限制自愿中断时同时不可用 Pod 数/比例 |
| 拓扑分布约束 | topologySpreadConstraints | 控制 Pod 在节点/可用区间分布偏移 |
| 无头服务 | Headless Service | `clusterIP: None`，为每个 Pod 发布 DNS 记录 |
| 内部负载均衡 | Internal LoadBalancer (ILB) | 仅 VPC 内可达的 LB 服务 |
| 工作负载身份 | Workload Identity (WI) | KSA ↔ GSA 无密钥映射机制 |
| Google 服务账号 | GSA | GCP IAM 中代表工作负载的身份 |
| Kubernetes 服务账号 | KSA | Pod 运行时身份，可注解绑定 GSA |
| 可能扮演 | actAs / `iam.serviceAccountUser` | 以另一 SA 身份运行资源的权限 |
| 统一桶级访问 | Uniform Bucket-Level Access (UBLA) | 仅用 IAM 控制 GCS 访问，禁用 ACL |
| 公共访问预防 | Public Access Prevention (PAP) | 强制禁止对桶的公开访问 |
| 死信队列 | Dead-Letter Queue (DLQ) | 多次投递/解析失败消息的隔离位置 |
| 托管 Prometheus | Google Cloud Managed Service for Prometheus (GMP) | GKE 托管采集/存储 Prometheus 指标 |
| PodMonitoring | PodMonitoring | GMP Managed Collection 的抓取配置 CRD |
| 产物分析 | Artifact Analysis | Artifact Registry 的漏洞与元数据扫描 |
| 二进制授权 | Binary Authorization | 基于证明的镜像部署准入控制 |
| 服务等级指标/目标 | SLI / SLO | 可度量信号与目标阈值 |
| 错误预算 | Error Budget | 1 − SLO 允许的失败额度 |
| 恢复点/恢复时间目标 | RPO / RTO | 可容忍的数据丢失窗口 / 服务中断时长 |
| 客户管理加密密钥 | CMEK | 用 Cloud KMS 密钥加密 GCP 服务数据 |
| VPC 服务边界 | VPC Service Controls | 防止数据越界外流的逻辑边界 |
| 软件物料清单 | SBOM | 组件清单，用于供应链合规 |
| DCO / DCU | Dataproc Serverless 资源单位 | 批处理计费单位（DCU-小时） |

---

## 第 16 章 官方链接

| 主题 | 链接 |
| --- | --- |
| GKE 文档 | https://cloud.google.com/kubernetes-engine/docs |
| GKE Workload Identity | https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity |
| GKE 网络概览 | https://cloud.google.com/kubernetes-engine/docs/concepts/network-overview |
| GKE 集群加固 | https://cloud.google.com/kubernetes-engine/docs/how-to/hardening-your-cluster |
| Workload Identity Federation / IAM | https://cloud.google.com/iam/docs/workload-identity-federation |
| IAM 概览（角色/成员/策略） | https://cloud.google.com/iam/docs/overview |
| Secret Manager | https://cloud.google.com/secret-manager/docs |
| Cloud Storage | https://cloud.google.com/storage/docs |
| Cloud Storage 生命周期管理 | https://cloud.google.com/storage/docs/lifecycle |
| Artifact Registry | https://cloud.google.com/artifact-registry/docs |
| Artifact Analysis | https://cloud.google.com/artifact-analysis/docs |
| Binary Authorization | https://cloud.google.com/binary-authorization/docs |
| Cloud Monitoring | https://cloud.google.com/monitoring/docs |
| 托管 Prometheus（GMP） | https://cloud.google.com/stackdriver/docs/managed-prometheus |
| Cloud Logging | https://cloud.google.com/logging/docs |
| Cloud Workflows | https://cloud.google.com/workflows/docs |
| Cloud Scheduler | https://cloud.google.com/scheduler/docs |
| VPC 文档 | https://cloud.google.com/vpc/docs |
| Cloud NAT | https://cloud.google.com/nat/docs |
| Pub/Sub | https://cloud.google.com/pubsub/docs |
| Dataflow | https://cloud.google.com/dataflow/docs |
| Dataproc Serverless | https://cloud.google.com/dataproc-serverless/docs |
| BigLake | https://cloud.google.com/biglake/docs |
| Cloud KMS | https://cloud.google.com/kms/docs |
| VPC Service Controls | https://cloud.google.com/vpc-service-controls/docs |
| Google Cloud 架构框架：成本优化 | https://cloud.google.com/architecture/framework/cost-optimization |
| Terraform Google Provider | https://registry.terraform.io/providers/hashicorp/google/latest/docs |
| Terraform GCS 后端 | https://developer.hashicorp.com/terraform/language/backend/gcs |
| Helm 文档 | https://helm.sh/docs |
| Kubernetes 文档 | https://kubernetes.io/docs |
| Kubernetes NetworkPolicy | https://kubernetes.io/docs/concepts/services-networking/network-policies |
| Kubernetes Pod 安全标准 | https://kubernetes.io/docs/concepts/security/pod-security-standards |

---

## 附录 A：本课程与仓库文档的映射与维护

| 课程章节 | 对应仓库资产 | 对应仓库文档 |
| --- | --- | --- |
| 第 1–3 章 | `infra/*.tf`、`infra/workflows/submit_batch.yaml` | README「架构」「目录结构」 |
| 第 4 章 | `charts/clickhouse/**` | README「生产部署差异」、docs/security.md §3 |
| 第 5 章 | `infra/iam.tf`、`infra/storage.tf`、`scripts/bootstrap.sh` | docs/security.md §5、docs/operations.md §5 |
| 第 6 章 | `infra/storage.tf` | docs/operations.md §3 |
| 第 7 章 | `infra/monitoring.tf`、`charts/clickhouse/templates/podmonitoring.yaml` | docs/operations.md §1–§2、§7 |
| 第 8 章 | `scripts/pin-images.py`、`scripts/check-images.py`、`.github/workflows/ci.yml` | docs/security.md §2、§6、§7 |
| 第 9 章 | `Makefile`、`infra/variables.tf` | docs/operations.md §8 |
| 第 10 章 | `infra/orchestration.tf`、`infra/workflows/submit_batch.yaml` | docs/operations.md §4.4、§7.5 |
| 第 11 章 | 全部 | docs/security.md §6 |

**维护约定**：每次修改 `infra/`、`charts/` 或 `scripts/` 时，若变更影响架构图、命令、IAM 矩阵、成本结构或排障步骤，请在同一个 PR 更新本课程对应章节，并在 CI 中保持 `make test`、`make lint`、`make cve` 全绿。课程内容基于仓库在写作时的状态（Terraform provider 锁定 6.50.0、Chart 0.1.0 / appVersion 26.3、Dataproc runtime 2.3），如与实际仓库不一致，以仓库文件为准并提交修正。

---

> 课程结束。建议下一步：完成第 12 章全部实验，并在 dev 环境演练一次"DLQ 告警 → 定位 → 回放"与一次"密码轮换 → 回滚"，把结果记录到你的运维笔记。

