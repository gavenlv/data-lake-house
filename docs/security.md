# 安全与 CVE 治理

## 1. 设计原则

1. **托管优先**：控制面（GKE、Pub/Sub、Dataflow、Dataproc Serverless、GCS、BigLake Metastore、Secret Manager、Artifact Registry）由 Google 负责补丁与升级，用户侧不运行这些组件，CVE 暴露面最小。
2. **自托管面最小化**：集群内仅 ClickHouse（`clickhouse-server`、`clickhouse-keeper`）一个自研 Chart，不引入 Kafka、Hadoop、Trino、Spark 常驻集群，也不依赖任何第三方 Helm Chart。
3. **不可变制品**：镜像 tag + digest 双锁定，禁止 `:latest`；Python 依赖精确版本锁定；CI 强制 CVE 门禁。
4. **最小权限与无静态密钥**：每个组件独立服务账号；ClickHouse 通过 Workload Identity 绑定 GSA；数据库密码存 Secret Manager，运行时通过 Kubernetes Secret 注入环境变量。

## 2. CVE 治理流程

### 2.1 容器镜像

| 阶段 | 措施 | 位置 |
| --- | --- | --- |
| 准入 | 仅允许官方 `clickhouse/clickhouse-server`、`clickhouse/clickhouse-keeper` 镜像；禁止 `:latest` | `scripts/check-images.py`、CI |
| 锁定 | `make pin-images` 解析并写回多架构 manifest digest | `charts/clickhouse/values.yaml` |
| 扫描 | 建议先同步到 Artifact Registry，由 Artifact Analysis 自动扫描（推送即扫）；只允许无高危/严重漏洞的 digest 上线 | `infra/storage.tf`（仓库 + `containerscanning`/`containeranalysis` API） |
| 强制 | 接入 Binary Authorization 后设置 `enable_binary_authorization = true`，只允许带证明的镜像部署 | `infra/gke.tf`、`infra/variables.tf` |
| 响应 | 关注 ClickHouse security advisories；升级 = 改 tag → `make pin-images` → 扫描 → `helm upgrade` | `docs/operations.md` §4.2 |

镜像同步与扫描参考命令（在具备 Docker 与 gcloud 的环境中）：

```bash
REGION=asia-east1
REPO=${REGION}-docker.pkg.dev/${PROJECT_ID}/lakehouse
docker pull clickhouse/clickhouse-server:26.3
docker tag  clickhouse/clickhouse-server:26.3 ${REPO}/clickhouse-server:26.3
docker push ${REPO}/clickhouse-server:26.3
gcloud artifacts docker images scan ${REPO}/clickhouse-server:26.3 --location=${REGION} --format=json
```

通过后把 Chart values 中 `repository` 改为 `${REPO}/clickhouse-server` 并写入对应 digest。

### 2.2 Python 依赖（Dataflow worker）

- `pipelines/streaming/requirements.txt` 精确版本：`apache-beam[gcp]==2.78.0`、`clickhouse-connect==1.14.0`。
- CI 执行 `pip-audit -r pipelines/streaming/requirements.txt`，发现已知 CVE 直接失败（`.github/workflows/ci.yml`）。
- 升级流程：修改版本 → 本地跑单测 → 提交触发 CI → 用 `make stream-update` 灰度更新 Dataflow。
- 更高保障：发布前用 `pip-compile --generate-hashes` 生成带哈希锁文件，并在 Dataflow 参数中使用该文件。

### 2.3 PySpark / Iceberg 依赖

- 仅使用 Apache Iceberg 官方发布的 `iceberg-spark-runtime` 与 `iceberg-gcp-bundle`，版本集中在 `infra/variables.tf`（`iceberg_spark_runtime`、`iceberg_gcp_bundle`）与 `Makefile`。
- 升级前在 Dataproc Serverless 上跑一次 `maintenance-run` / `batch-run` 验证兼容性。

### 2.4 自身代码

- 流式转换逻辑为纯 Python 标准库实现（`pipelines/streaming/transforms.py`），无额外第三方解析依赖。
- 单元测试覆盖字段校验与边界（24 个用例）；CI 必跑。
- 依赖清单变化、Dockerfile/Chart 变更需 Code Owner 评审。

## 3. 集群与容器加固

Chart 已内置：

- 非 root 运行（uid/gid 101）、`fsGroup: 101`、`seccompProfile: RuntimeDefault`
- `readOnlyRootFilesystem: true`，仅挂载数据/日志/临时目录的 emptyDir 与 PVC
- `allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]`
- Keeper 关闭 ServiceAccount token 自动挂载
- 默认镜像 `default` 用户锁定为仅 `127.0.0.1/::1`
- 读写账号分离：`lakehouse`（默认 profile）仅供管道与运维；`reader`（`readonly=1`）供 BI/临时查询
- 所有敏感配置通过 Secret 注入，Chart 与 values 不保存明文密码
- Keeper 与 Server 均配置就绪/存活探针与 `terminationGracePeriodSeconds`
- GKE 节点池：Shielded VM（Secure Boot + Integrity Monitoring）、COS_CONTAINERD、专用节点 SA、自动修复/升级、维护窗口内滚动、ClickHouse 节点池独占污点且不使用 Spot

## 4. 网络隔离

| 层 | 措施 |
| --- | --- |
| GKE | 私有节点（无公网 IP），仅通过 Cloud NAT 访问必要外网；私有控制面网段 + `master_authorized_cidrs` 白名单 |
| 数据面 | ClickHouse 不暴露公网：Service 使用 GKE Internal LoadBalancer；NetworkPolicy 仅允许 `10.0.0.0/8` 与同实例 ClickHouse 组件访问 8123/9000/9009/9010/9181/9234；生产 overlay 额外配置 `loadBalancerSourceRanges` |
| 存储 | GCS 开启 Uniform Bucket-Level Access、Public Access Prevention enforced、版本化 |
| 采集 | Pub/Sub 订阅带死信策略（5 次失败进 DLQ），DLQ 独立订阅保留 7 天用于排障回放 |

> 说明：ClickHouse 的 Internal LB 目前是 VPC 内明文传输。跨 VPC/混合云接入前请增加 TLS（ClickHouse `<tcp_port_secure>` / HTTPS）或使用 Private Service Connect；只在受信 VPC 内使用的当前形态满足最小暴露面要求。

## 5. 身份与权限（IAM）

| 服务账号 | 用途 | 授予角色 |
| --- | --- | --- |
| `lakehouse-nodes` | GKE 节点 | `logging.logWriter`、`monitoring.metricWriter`、`monitoring.viewer`、`stackdriver.resourceMetadata.writer`、`artifactregistry.reader` |
| `lakehouse-streaming` | Dataflow worker | `dataflow.worker`、`pubsub.subscriber`、`pubsub.viewer`、lake 桶 `storage.objectAdmin`、写入账号 Secret `secretmanager.secretAccessor` |
| `lakehouse-batch` | Dataproc Serverless 运行时 | `dataproc.worker`、`biglake.editor`、lake 桶 `storage.objectAdmin` |
| `lakehouse-orchestrator` | Cloud Workflows | `dataproc.editor`、lake 桶 `storage.objectViewer`、对 `lakehouse-batch` 的 `iam.serviceAccountUser` |
| `lakehouse-scheduler` | Cloud Scheduler | `workflows.invoker`、对 `lakehouse-orchestrator` 的 `iam.serviceAccountUser` |
| `lakehouse-clickhouse` | ClickHouse Pod（Workload Identity） | lake 桶 `storage.objectViewer`；KSA `lakehouse/clickhouse` 绑定 `iam.workloadIdentityUser` |

原则：不授予 `roles/owner`、`roles/editor`；需要访问 Secret Manager 的只有 `lakehouse-streaming`（且仅限写入账号 Secret）。生产建议为 Terraform 执行者使用单独的项目/文件夹级 IAM 与审计。

## 6. 平台级增强（按合规要求补齐）

以下能力已预留配置或接口，但未默认开启，按需要补齐：

- **CMEK**：给 GCS 桶、Secret Manager、GKE 节点盘、ClickHouse PVC（通过 StorageClass）配置 Cloud KMS 密钥；需为 GCS/Compute 服务代理授予 `roles/cloudkms.cryptoKeyEncrypterDecrypter`。
- **VPC Service Controls**：把 GCS、BigLake、Pub/Sub、Dataflow、Artifact Registry 纳入服务边界，防止数据外泄。
- **Binary Authorization**：配置 attestor/证明后设 `enable_binary_authorization = true`。
- **镜像托管**：将 `values.yaml` 的 `repository` 指向 Artifact Registry 私有仓库并启用 `REQUIRE_DIGEST=1` 严格门禁 + 定期重新扫描。
- **Cloud Audit Logs**：数据访问日志（GCS Data Access、BigQuery/BigLake Data Access）默认可能未开启，按审计要求开启。
- **GitHub Actions 供应链**：建议把 `.github/workflows/ci.yml` 中的 `uses:` 固定到 commit SHA，并对生产部署启用 Environment 审批保护。

## 7. 安全检查清单（上线前逐项确认）

- [ ] `terraform.tfvars`：`deletion_protection = true`、`master_authorized_cidrs` 收敛到办公网/VPN 出口 IP
- [ ] `alert_notification_channel_ids` 已配置告警通知渠道
- [ ] `make pin-images` 已执行且 digest 已提交；`REQUIRE_DIGEST=1` 检查通过
- [ ] 镜像已通过 Artifact Analysis 扫描，无严重/高危漏洞
- [ ] 生产使用 `charts/clickhouse/values-prod.yaml`（多 shard / 多副本 / PDB / PodMonitoring）
- [ ] 生产 `general_spot = false`，ClickHouse 节点池 ≥ 2 节点
- [ ] Terraform state 已迁移到 GCS 远端并开启版本化
- [ ] Secret 版本已生成，`clickhouse-credentials` 仅存在于命名空间内，无明文密码进入 Git
- [ ] `pip-audit` 通过；单测与 `helm lint` / `terraform validate` CI 全绿
