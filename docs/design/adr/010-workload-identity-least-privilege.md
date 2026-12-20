# ADR-010：Workload Identity + 分组件最小权限服务账号

- 状态：Accepted
- 日期：2026-12
- 关联：[02-technology-selection.md](../02-technology-selection.md) §3.10、[05-security-architecture.md](../05-security-architecture.md) §3

## 背景

平台组件需要访问 GCS、BigLake、Secret Manager、Pub/Sub、Dataproc 等 GCP 资源。若使用：

- 节点默认服务账号承担所有权限：任一 Pod 可访问全部资源；
- 导出 JSON key 文件：存在长期密钥泄露、轮换与审计难题。

同时 ClickHouse 内部需要写账号/只读账号分离，避免 BI 或验证脚本误写生产数据。

## 决策

1. **Workload Identity**：GKE 集群启用 `workload_identity_config`（`<project>.svc.id.goog`）；ClickHouse 使用 KSA `lakehouse/clickhouse` 绑定 GSA `lakehouse-clickhouse`（`roles/iam.workloadIdentityUser`），仅授予桶 `storage.objectViewer`。
2. **按组件拆分 6 个服务账号**（`infra/iam.tf`）：
   - `lakehouse-nodes`：日志/指标/元数据/拉镜像基础权限；
   - `lakehouse-streaming`：Dataflow worker + Pub/Sub 订阅 + 桶对象读写 + 写入密码 Secret accessor；
   - `lakehouse-batch`：Dataproc worker + BigLake editor + 桶对象读写；
   - `lakehouse-orchestrator`：Dataproc editor + 桶只读 + impersonate batch SA；
   - `lakehouse-scheduler`：Workflows invoker + impersonate orchestrator SA；
   - `lakehouse-clickhouse`：桶只读 + WI 绑定。
3. **无静态密钥**：所有运行身份由 GCP 托管令牌/Workload Identity 提供；Terraform 不创建 SA key。
4. **ClickHouse 账号分离**：写入用户 `lakehouse`（Dataflow/DDL）与只读用户 `reader`（readonly profile，供 BI/验证脚本）；`default` 仅本地登录；两个密码分别存 Secret Manager。
5. **Secret 值不落 Terraform state**：Terraform 创建 Secret 壳，`scripts/bootstrap.sh` 生成随机密码版本；`make secrets` 同步到 K8s Secret；Dataflow 通过 `secretAccessor` 读取。

## 候选方案与权衡

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| Workload Identity + 多 SA | 无静态密钥；权限隔离；令牌短期自动轮换 | IAM 绑定数量多、需要维护权限矩阵 | **采用** |
| 单节点默认 SA | 简单 | 任一 Pod 拥有节点全部权限，blast radius 巨大 | 不选 |
| 导出 SA JSON key 挂 Secret | 跨平台通用 | 长期密钥泄露风险、轮换复杂 | 不选 |
| 单一组件 SA 共用 | 减少配置 | 违反最小权限，某组件被攻破影响全平台 | 不选 |

## 结果

### 正面

- 静态密钥为零；权限按调用链收紧（例如 Scheduler 不能直接调 Dataproc，Streaming 不能读只读密码）。
- 读写账号分离降低误操作与权限扩散；只读可用独立轮换。
- 可审计：每个组件的调用在 Cloud Audit Logs 中有明确主体。

### 代价与风险 / 缓解

- IAM 绑定多、审计复杂：文档化权限矩阵（05 文档 §3.1），定期复核。
- 当前 `streaming`/`batch` 对桶为 `objectAdmin`（桶级）：单桶单环境可接受；多租户时按前缀条件/拆桶收紧（残余风险，见 05 文档 §6）。
- ClickHouse 内部仍基于密码认证（非 WI 直连）：密码由 Secret Manager 管理并可轮换；网络限内网。未来可探索 TLS/mTLS 或 ClickHouse 外部认证集成。

## 重评触发条件

- 需要项目/租户级更强隔离（独立项目、VPC-SC、细化 IAM Conditions）；
- 引入更多组件或跨项目访问，需要重新设计权限边界；
- ClickHouse 需要与 Workload Identity 直接集成认证或更强 mTLS。

## 相关文件

- [infra/iam.tf](../../../infra/iam.tf)
- [infra/storage.tf](../../../infra/storage.tf)（Secret 壳）
- [scripts/bootstrap.sh](../../../scripts/bootstrap.sh)
- [charts/clickhouse/templates/serviceaccount.yaml](../../../charts/clickhouse/templates/serviceaccount.yaml)
- [charts/clickhouse/templates/configmap-server.yaml](../../../charts/clickhouse/templates/configmap-server.yaml)
