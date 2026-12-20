# ADR-009：Terraform + 自研轻量 Helm Chart

- 状态：Accepted
- 日期：2026-12
- 关联：[02-technology-selection.md](../02-technology-selection.md) §3.9、[README.md](../../../README.md)

## 背景

平台需要可重建、可评审、可回滚的基础设施与 Kubernetes 部署模板：

- GCP 资源：VPC、NAT、GKE、节点池、GCS、Pub/Sub、IAM、Secret Manager、Workflow、Scheduler、Monitoring；
- Kubernetes 资源：ClickHouse/Keeper StatefulSet、Service、ConfigMap、NetworkPolicy、PDB、PodMonitoring。

约束：环境隔离可复制、变更必须可审阅、避免手工控制台漂移、减少第三方 chart/operator 依赖风险。

## 决策

- **基础设施**：Terraform（`infra/`，google provider `~> 6.0`，提交 `.terraform.lock.hcl`）：
  - 所有资源由 Terraform 声明；资源命名前缀 `lakehouse-<env>`；
  - 敏感值（ClickHouse 密码）不在 Terraform state：Secret 壳由 Terraform 创建，值由 `bootstrap.sh` 生成写入 Secret Manager；
  - 远端 state 示例见 `infra/backend.tf.example`；环境变量化（`terraform.tfvars.example`）。
- **Kubernetes 部署**：自研 Helm Chart `charts/clickhouse`（无第三方依赖）：
  - values 控制 shards/replicas/镜像/digest/资源/PVC/Service/NetworkPolicy/PDB/PodMonitoring；
  - `values-prod.yaml` 作为生产 overlay；
  - 通过 `configMap` checksum 触发滚动更新；
  - KSA 通过 Makefile 注入 GSA 邮箱实现 Workload Identity。
- **CI 校验**：`terraform fmt -check`、`terraform validate`、`helm lint`/`helm template`（默认与 prod）、`scripts/check-images.py`、单测、`pip-audit`。

## 候选方案与权衡

### IaC

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| Terraform | 覆盖全、plan 可审阅、生态成熟、lock 可复现 | 需管理 state 与锁；与 K8s 资源分两套工具 | **采用** |
| Config Connector | CRD 统一管理 GCP 资源 | 需先有 GKE 集群（引导问题）；CRD/版本升级风险 | 备选演进 |
| Pulumi | 多语言、类型安全 | 引入另一语言与状态工具，团队认知成本 | 不选 |
| Deployment Manager | GCP 原生 | 官方已弃用 | 不选 |

### Helm

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| 自研轻量 Chart | 无第三方 CRD/Operator 依赖；模板透明、可审计；精确表达 shard/replica ordinal 映射 | 无自动故障转移/扩缩/rebalance；升级需 Runbook | **采用** |
| ClickHouse Operator | 自动化运维能力 | 引入 Operator 依赖、权限、CVE 与版本升级跟进 | 备选（规模增大） |
| 官方示例 YAML 后 apply | 原生简单 | 无模板参数化、环境差异难管理 | 不选 |

## 结果

### 正面

- 环境可重建：`tf-apply` + `bootstrap` + `pin-images` + `helm-install` + `ddl` + `stream-deploy` 有明确顺序且可复现。
- 变更影响可见：`terraform plan` 与 Helm template diff 便于评审。
- 依赖最小：仅有 Terraform provider 与 Helm 自身；部署产物无 Operator CRD。

### 代价与风险 / 缓解

- Terraform state 管理是单点：需配置加密远端 backend（GCS bucket + 锁）与访问控制；默认本地 state 仅适合单机开发。
- 两套工具边界：GCP 资源在 Terraform，集群内资源在 Helm；需要明确是否需要 Terraform 管理部分 K8s 资源（当前由 Makefile/Helm 管理）。
- 自研 Chart 的维护成本：升级/新特性需自己实现；通过 CI lint/template 与文档降低风险。
- 生产 `helm upgrade` 需理解 PDB/滚动策略与节点池容量，避免 Disruption。

## 重评触发条件

- 需要 GitOps（Argo CD/Flux）统一管理多集群环境；
- 希望用 K8s CRD 原生声明 GCP 资源（引入 Config Connector/Pulumi）；
- ClickHouse 规模需要 Operator 自动化能力（与 ADR-006 一起重评）。

## 相关文件

- [infra/](../../../infra/)
- [charts/clickhouse/](../../../charts/clickhouse/)
- [.github/workflows/ci.yml](../../../.github/workflows/ci.yml)
- [scripts/check-images.py](../../../scripts/check-images.py)
