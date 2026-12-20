# 05 安全架构设计（Security Architecture）

本文档从架构视角说明信任边界、威胁模型、身份与网络隔离、数据保护、供应链安全与审计；具体操作流程与检查清单见 [docs/security.md](../security.md)。

## 1. 安全目标与原则

| 目标 | 含义 | 架构体现 |
| --- | --- | --- |
| 最小权限 | 每个组件只拥有完成其职责的最小能力 | 6 个独立服务账号；Dataflow 仅订阅+读写桶+读写入密码 Secret；ClickHouse KSA 仅 GCS 只读；orchestrator 只能提交 batch 且仅能 impersonate batch SA |
| 消除长期密钥 | 尽可能不使用静态 JSON key | GKE Workload Identity（KSA↔GSA）；云服务间通过附加 SA 身份调用；ClickHouse 密码只在 Secret Manager 与集群内 Secret |
| 最小暴露面 | 不把管理面/数据面暴露到不必要的网络 | GKE 私有节点 + 私有控制面 + master authorized networks；ClickHouse 仅 Internal LB + NetworkPolicy；节点无公网 IP、统一 NAT 出口；桶禁公网 |
| 数据不可抵赖与可追溯 | 知道谁在何时改了什么、数据从哪来 | Cloud Audit Logs、GCS 版本化、Workflow 执行记录、Git 版本、镜像 digest、事件 `event_id/ts` |
| 供应链可控 | 依赖与镜像来源清晰、可扫描、可阻断 | 托管优先；官方镜像 + digest 固定；Artifact Registry + Artifact Analysis；CI `pip-audit`；可选 Binary Authorization；Terraform lock |
| 默认安全与可审计的取舍 | 安全配置默认开启；高风险增强能力显式开关并记录 | 桶 PAP enforced、UBLA、NetworkPolicy 默认开、非 root Pod；Binary Authorization 默认关（需签名流程就绪再开），由变量控制并在文档说明 |

## 2. 信任边界与威胁模型

```mermaid
flowchart TB
    subgraph Untrusted["不可信 / 低信任域"]
        INT["公网 / 外部输入"]
        PROD["业务生产者（上游）<br/>凭据持有者 / 待审计"]
    end

    subgraph DataPlane["GCP 项目：数据面（受信但按最小权限隔离）"]
        PS["Pub/Sub<br/>Topic/订阅/DLQ"]
        DF["Dataflow workers<br/>lakehouse-streaming SA"]
        CH["ClickHouse 集群<br/>lakehouse-clickhouse SA<br/>reader/writer 账号"]
        SM["Secret Manager<br/>两个密码 Secret"]
        GCS["GCS Bucket<br/>版本化 + PAP enforced"]
        BL["BigLake REST Catalog"]
        DP["Dataproc Serverless<br/>lakehouse-batch SA"]
        WF["Cloud Workflows<br/>lakehouse-orchestrator SA"]
        SCH["Cloud Scheduler<br/>lakehouse-scheduler SA"]
        MON["Cloud Monitoring"]
    end

    subgraph Mgmt["管理与构建域"]
        IAM["IAM / Workload Identity"]
        TF["Terraform（CI/管理员）"]
        AR["Artifact Registry + Analysis"]
        GH["GitHub Actions CI"]
    end

    INT -.->|"仅经授权入口写入事件"| PS
    INT -.->|"禁止访问"| CH
    PROD -->|"publish（publisher 权限）"| PS
    DF -->|"订阅消费/ACK"| PS
    DF -->|"写入 bronze/deadletter"| GCS
    DF -->|"insert lakehouse 用户"| CH
    DF -->|"secretAccessor 写入密码"| SM
    CH -->|"internal LB 8123（仅 10.0.0.0/8）"| DF
    DP -->|"读取 bronze / 读写 Iceberg 文件"| GCS
    DP <-->|"REST + vended credentials"| BL
    WF -->|"dataproc batches.create"| DP
    SCH -->|"OAuth 调用 workflows"| WF
    TF -->|"声明式管理"| DataPlane
    TF -->|"声明式管理"| Mgmt
    GH -->|"镜像构建/扫描/pip-audit"| AR
    DF -.->|"指标/日志"| MON
    CH -.->|"9363 指标"| MON
```

### 2.1 威胁模型（STRIDE 摘要）

| 威胁 | 典型场景 | 现有控制 | 残余风险与演进 |
| --- | --- | --- | --- |
| Spoofing（身份伪造） | 伪造服务或调用方访问 ClickHouse/GCS | IAM 身份 + Workload Identity；ClickHouse NetworkPolicy 仅 10.0.0.0/8；default 用户仅 localhost；密码认证 | 同 VPC 内横向访问仍可能尝试；生产可叠加 ILB `loadBalancerSourceRanges` 收紧、VPC-SC、私有证书/mTLS |
| Tampering（篡改数据） | 未授权写入 bronze/ClickHouse/工作流参数 | 组件 SA 最小权限；桶 PAP/UBLA；Git + Terraform plan 评审；Iceberg/GCS 版本化 | streaming/batch SA 当前对桶为桶级 `objectAdmin`（见 §6 残余风险）；建议按前缀/独立桶收紧 |
| Repudiation（抵赖） | 无法追溯谁改了配置或数据 | Cloud Audit Logs（管理/数据访问日志需确认开启）；Workflow 执行历史；Git 提交历史；镜像 digest | 需要为数据面访问日志配置集中留存与告警（GCS data_access、Secret access） |
| Information Disclosure（信息泄露） | 桶公开、Pod 越权、日志打印密码、公网暴露 DB | PAP enforced + UBLA；私有节点/控制面；Internal LB；日志中不打印密码；只读账号隔离 | 日志/错误中可能包含事件 payload（业务数据），日志保留与访问需治理；PII 需前置脱敏 |
| Denial of Service（拒绝服务） | 事件洪峰、超长字段、恶意 payload、查询风暴 | 流控 BLOCK 背压；字段长度/payload 上限；Dataflow/Pub/Sub 弹性；DLQ；ClickHouse 批量写入与 parts 监控 | 查询侧超时/并发限制与配额可按需配置（`max_concurrent_queries` 等）；DLQ 需消费告警 |
| Elevation of Privilege（提权） | 容器逃逸、SA 权限过大、operator/CRD 提权 | 非 root、seccomp RuntimeDefault、无 hostPath/hostNetwork；不引入 Operator CRD；最小 SA；Binary Authorization 可选 | 报表/BI 使用 reader 只读；master authorized CIDR 默认过宽需生产收紧；需要 Namespace 级 RBAC 审计 |

### 2.2 关键攻击面与缓解

1. **ClickHouse 管理面/数据面**：不在公网；仅 GKE 内网与同 VPC（Dataflow）访问；`reader` 只读、`lakehouse` 写入；default 仅 localhost；密码来自 Secret Manager（不硬编码）；HTTPS 由 ILB/Cluster 内链路承担（同 VPC 内；如需端到端 TLS 可在 Chart 扩展启用 ClickHouse TLS 与客户端配置）。
2. **GCS 数据桶**：`public_access_prevention = enforced` + `uniform_bucket_level_access = true` + `force_destroy = false` + 版本化；仅指定 SA 可访问。
3. **GKE 控制面**：私有控制面（`enable_private_endpoint = false` 表示控制面有端点但节点私有；通过 `master_authorized_networks_config` 限制可访问源）；生产应将 `master_authorized_cidrs` 收紧到 bastion/CI 出口 IP。
4. **镜像与依赖**：官方镜像、digest 固定、Artifact Analysis、CI `pip-audit`；生产者示例 Dockerfile 非 root（uid 10001）、`readOnlyRootFilesystem`、drop ALL capabilities、/tmp emptyDir（见 `examples/orders-realtime/k8s/producer-deployment.yaml`）。
5. **工作流与调度**：Scheduler SA 只能调 Workflow 且仅能 impersonate orchestrator SA；orchestrator SA 只能提交 Dataproc batch 且仅能 impersonate batch SA；Workflow 入参来自管理员/调度，不接受不可信外部输入直接作为代码路径。

## 3. 身份与访问架构

### 3.1 服务账号与权限矩阵（与 `infra/iam.tf` 一致）

| 服务账号 | 用途 | 授予角色/权限 | 设计理由 |
| --- | --- | --- | --- |
| `lakehouse-nodes` | GKE 节点基础 SA（配合 metadata/GKE） | `logging.logWriter`、`monitoring.metricWriter`、`monitoring.viewer`、`stackdriver.resourceMetadata.writer`、`artifactregistry.reader` | 节点只负责日志/指标/拉镜像；业务 Pod 通过 Workload Identity 使用专属 SA |
| `lakehouse-streaming` | Dataflow worker | `dataflow.worker`、`pubsub.subscriber`、`pubsub.viewer`、桶级 `storage.objectAdmin`、写入密码 Secret 的 `secretmanager.secretAccessor` | 可消费订阅、写 bronze/deadletter、读写入密码写 ClickHouse；不能读只读密码/不能改 IAM/批处理 |
| `lakehouse-batch` | Dataproc Serverless | `dataproc.worker`、`biglake.editor`、桶级 `storage.objectAdmin` | 读写 GCS/Iceberg 与 catalog；不授予 Secret 访问 |
| `lakehouse-orchestrator` | Cloud Workflows 运行身份 | `dataproc.editor`、桶 `storage.objectViewer`、对 batch SA 的 `iam.serviceAccountUser` | 可提交 batch 并校验 `mainPythonFileUri` 可读；仅能 impersonate batch SA |
| `lakehouse-scheduler` | Cloud Scheduler 调用 Workflows | `workflows.invoker`、对 orchestrator SA 的 `iam.serviceAccountUser` | 只能触发工作流并 impersonate orchestrator；不能直接操作 Dataproc |
| `lakehouse-clickhouse` | GKE ClickHouse Pod（WI） | 桶 `storage.objectViewer`；WI 绑定 `serviceAccount:<project>.svc.id.goog[lakehouse/clickhouse]` | ClickHouse 当前只需读桶（如未来导出/备份可扩展）；不授予写入/管理权限 |

**身份流（Workload Identity 与调用链）**：

```mermaid
sequenceDiagram
    autonumber
    participant Pod as ClickHouse Pod<br/>KSA lakehouse/clickhouse
    participant WI as GKE Metadata / Workload Identity
    participant GSA as GSA lakehouse-clickhouse
    participant GCS as GCS Bucket

    Pod->>WI: 请求默认凭据（KSA 身份）
    WI->>GSA: 池映射 + iam.workloadIdentityUser 绑定
    GSA-->>Pod: 短期 OAuth 访问令牌
    Pod->>GCS: 访问（storage.objectViewer）

    Note over Pod,GCS: 无 JSON key 文件；令牌短期自动轮换；权限随 GSA IAM 变化即时生效
```

```mermaid
flowchart TB
    SCH["Cloud Scheduler job<br/>OAuth: lakehouse-scheduler"] -->|"workflows.invoker<br/>+ serviceAccountUser(orchestrator)"| WF["Cloud Workflows execution<br/>运行身份: lakehouse-orchestrator"]
    WF -->|"dataproc batches.create<br/>environmentConfig.serviceAccount=lakehouse-batch"| DP["Dataproc Serverless<br/>运行身份: lakehouse-batch"]
    DP -->|"biglake.editor + GCS objectAdmin"| DATA["Iceberg / GCS"]
    WF -->|"storage.objectViewer 校验脚本 URI"| GCS2["GCS pipelines/"]
```

### 3.2 ClickHouse 认证与账号设计

| 账号 | 来源 | 权限 | 用途 | 保护 |
| --- | --- | --- | --- | --- |
| `default` | ClickHouse 内置 | 仅允许 `127.0.0.1` / `::1` 本地登录 | 集群内管理/引导 | 不允许远程；不用于应用 |
| `lakehouse` | `users.d`（密码来自 K8s Secret `clickhouse-credentials` key `password`） | 可写/建表（`ON CLUSTER` 运维执行） | Dataflow 写入、DDL、运维 | 密码仅存 Secret Manager 最新版本并同步到 K8s Secret；定期轮换（playbook 见 operations §5） |
| `reader` | `users.d`（key `reader_password`） | `readonly` profile（只读查询） | 看板/BI、`verify_e2e.sh`、临时查询 | 与写密码独立；可单独轮换而不影响写入 |

- 密码由 `scripts/bootstrap.sh` 生成随机值写入 Secret Manager（幂等：已有版本则跳过）；Terraform 只创建 Secret 壳不管理值，避免明文进 state。
- K8s Secret 由 `make secrets` 从 Secret Manager 拉取最新版本生成，Helm Chart 只引用 Secret 名与 key；`config.d`/`users.d` 通过环境变量渲染，不在 values 中硬编码密码。
- 本地开发/未配置前 secret 无版本时 `helm-install` 会失败，这是“安全失败（fail closed）”而非默认口令。

## 4. 网络与运行时安全架构

### 4.1 网络安全

| 控制 | 实现 | 作用 |
| --- | --- | --- |
| VPC 自定义 + 子网 | `infra/network.tf`：`auto_create_subnetworks=false`，节点子网、Pod/Service 二次网段与私有控制面 `/28` 分离 | 地址规划清晰、最小暴露 |
| Private Google Access | 子网 `private_ip_google_access=true` | 私有节点无公网 IP 也能访问 GCS/Pub/Sub 等 Google API |
| Cloud NAT | Cloud Router + NAT（`AUTO_ONLY`，日志仅错误） | 仅需出公网的操作（拉取外部镜像/包）经 NAT，节点无入站公网 |
| GKE 私有节点/控制面 | `enable_private_nodes=true`、`master_ipv4_cidr_block` | 节点无公网 IP；控制面与节点隔离网段 |
| Authorized Networks | `master_authorized_cidrs`（默认 `0.0.0.0/0` 仅便于上手，**生产必须收紧**） | 限制谁可访问 kube-apiserver |
| Dataplane V2 | `datapath_provider="ADVANCED_DATAPATH"` | 原生支持 Kubernetes NetworkPolicy |
| ClickHouse Internal LB | Service annotation `networking.gke.io/load-balancer-type: Internal` + 生产 `loadBalancerSourceRanges: 10.0.0.0/8` | 同 VPC（Dataflow worker）可访问，公网不可达 |
| NetworkPolicy | `allowedCidr: 10.0.0.0/8`，仅放行服务端口 | 限制 Pod 入站来源 |
| 无 Operator/CRD | 自研 Helm 不安装额外 CRD/扩展 | 减少集群提权与供应链面 |

### 4.2 运行时加固

- GKE：Shielded Nodes（Secure Boot + Integrity Monitoring）、COS_CONTAINERD、节点自动修复/升级、维护窗、升级策略 `maxUnavailable=0`、`max_surge=1`。
- 通用节点 Spot 仅用于可中断负载；ClickHouse 专用节点非 Spot + taint `workload=clickhouse:NoSchedule`，防止其他 Pod 抢占。
- ClickHouse Pod：`runAsNonRoot`、uid/gid 101、`seccompProfile: RuntimeDefault`、Pod 反亲/拓扑分布、PDB（生产 `minAvailable: 2`）、优雅终止 180s、配置通过 ConfigMap 挂载并带 checksum 触发滚动。
- 示例 Producer 容器（`examples/orders-realtime`）：非 root、只读根文件系统、drop ALL capabilities、/tmp emptyDir、GKE WI 注解、PUBLISH 权限仅 pubsub.publisher。
- 镜像供应链：生产要求固定 digest（`make pin-images`），CI `scripts/check-images.py` 校验；建议在构建流水线执行 Artifact Analysis 扫描并定期重新扫描（漏洞库变化）；Binary Authorization 可在签名/证明流程就绪后开启。

## 5. 数据保护、审计与合规

### 5.1 数据保护

- **传输中加密**：GCP 服务间通信默认 TLS；GCS/API 走 HTTPS；ClickHouse 在 VPC 内通过 Internal LB 通信（如需更强隔离可启用 ClickHouse TLS 与私有 CA/负载均衡策略，属扩展项）。
- **静态加密**：GCS/PVC/Secret Manager 由 Google 默认加密；有合规要求时可使用 CMEK（Cloud KMS）——需额外密钥管理与轮换，属扩展项。
- **数据最小化**：事件信封不含账号密码/支付卡等敏感信息；示例 `user_id` 为假名标识。生产接入 PII 必须在 producer/接入层前评估脱敏、字段级加密、访问控制与保留期限。
- **保留与删除**：GCS 生命周期、ClickHouse TTL、Iceberg 快照过期、版本控制（保留 3 个非当前版本）；合规删除请求需要同时覆盖 bronze/silver/gold/ClickHouse 与备份版本（当前脚手架未内置按主体删除工具，属治理扩展项）。
- **密钥管理**：Secret Manager 版本化；访问通过 SA IAM 控制；轮换遵循 [docs/operations.md](../operations.md) §5 顺序（先 drain 或做好重试/积压评估，再加新版本、同步 K8s Secret、滚动重启 ClickHouse、重提/恢复 Dataflow）。

### 5.2 审计与监控

| 审计对象 | 日志/记录 | 建议 |
| --- | --- | --- |
| GCP 管理操作 | Cloud Audit Logs（Admin Activity） | 默认开启；导出到集中日志桶并设置保留/告警（如 IAM 变更、集群删除保护关闭） |
| 数据面访问 | Cloud Audit Logs Data Access（GCS 读写、Secret 访问） | 生产开启关键桶/Secret 的数据访问日志；注意日志量与成本 |
| 调度与批处理 | Cloud Scheduler 执行历史、Cloud Workflows 执行记录（含入参与失败原因）、Dataproc batch 日志 | 失败告警/巡检；保留期限按合规设置 |
| ClickHouse | `system.query_log`（慢查询/失败查询）、`system.part_log`、`system.replicas` | 巡检脚本/看板；查询日志保留与访问控制 |
| 发布审计 | Git 提交、CI 产物、镜像 digest、Terraform plan/apply 记录 | 变更评审与可回滚依据 |

### 5.3 生产上线安全基线（架构视角）

1. 使用**独立 GCP 项目**承载生产（与 dev 隔离 IAM、配额、网络、计费），Terraform 使用独立 state 前缀/bucket（启用版本化与访问控制）。
2. 将 `master_authorized_cidrs` 收紧为堡垒机/CI 出口 IP；`deletion_protection=true`；`enable_binary_authorization=true`（在签名流程就绪后）。
3. 配置 `alert_notification_channel_ids`，确保 DLQ/积压告警可达；增加 ClickHouse 复制延迟/查询失败/写入失败/part 数告警（可按 operations 文档扩展）。
4. `make pin-images` 写入 digest 并提交；CI 中 `check-images.py` 强制；Producer 镜像 digest 固定并扫描。
5. 生产 ClickHouse 使用 `charts/clickhouse/values-prod.yaml`（2×2 + Keeper 3 + PDB + PodMonitoring），并确保节点池最小节点数满足反亲和与滚动升级需求。
6. 轮换 ClickHouse 密码（至少初始化后、人员变动后、疑似泄露时）；限制 Secret Manager 访问仅所需 SA。
7. 启用 Cloud Logging 对关键安全事件的告警（IAM 变更、Secret 访问异常、Bucket IAM 变更、GKE 节点池变更）。
8. 定期复核 IAM：移除未使用成员、检查 SA 角色是否仍最小化、复核 `objectAdmin` 是否可收敛为前缀级。

## 6. 残余风险与安全演进

| 残余风险 | 现状 | 演进建议 |
| --- | --- | --- |
| `streaming`/`batch` SA 对桶为桶级 `objectAdmin` | 单桶单环境可接受 | 按前缀 IAM Conditions 或按域拆桶并授予桶级/前缀级最小权限 |
| `master_authorized_cidrs` 默认 `0.0.0.0/0` | 便于开发上手，文档已标注 | 生产强制收紧（TF 校验/CI 检查变量） |
| ClickHouse VPC 内通信默认未强制 TLS | 依赖 VPC/ILB 隔离 | 开启 ClickHouse TLS、客户端证书/受控 CA；评估 VPC-SC |
| Binary Authorization 默认关闭 | 需要镜像签名/证明流程 | 建立 Cloud Build/KMS 签名流水线后开启并设 `PROJECT_SINGLETON_POLICY_ENFORCE` |
| 数据访问日志未默认全开 | 控制日志成本 | 生产开启关键数据面审计并导出集中分析 |
| 无按主体删除/合规擦除工具 | 保留策略以生命周期为主 | 建立 GDPR/CCPA 等删除工单流程与跨层清理作业 |
| 镜像扫描为按需/建议而非阻断 | 依赖 CI/发布纪律 | 将 Artifact Analysis 结果纳入发布门禁，高危阻断 |
| 多环境共用项目 | 前缀隔离 | 阶段 2 演进为项目级隔离与集中预算/告警 |

安全操作步骤、轮换 Playbook、CVE 治理与上线检查清单见 [docs/security.md](../security.md)；运维故障处置见 [docs/operations.md](../operations.md)。
