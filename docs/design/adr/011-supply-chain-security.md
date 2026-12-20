# ADR-011：供应链安全内建

- 状态：Accepted
- 日期：2026-12
- 关联：[02-technology-selection.md](../02-technology-selection.md) §3.11、[docs/security.md](../../security.md)

## 背景

需求明确要求“不能引入有 CVE 漏洞的开源包”。现实中无法保证零 CVE，工程上可行的是：**缩小第三方依赖面 + 来源可控 + 可持续扫描 + 可阻断发布 + 可快速升级**。平台包含托管 GCP 服务、ClickHouse 官方镜像、Python 依赖、Terraform provider 与 Helm 模板。

## 决策

1. **托管优先压缩自管面**：Pub/Sub、Dataflow、Dataproc、GCS、BigLake、Workflows、Scheduler、Secret Manager、Monitoring 均由 Google 负责底层补丁。
2. **官方镜像 + digest 固定**：
   - ClickHouse 使用官方 `clickhouse/clickhouse-server:26.3`、`clickhouse/clickhouse-keeper:26.3`；
   - `make pin-images` 解析真实 digest 写回 `charts/clickhouse/values.yaml`，`scripts/check-images.py` 在 CI 校验；
   - 示例 Producer 使用 `python:3.12-slim-bookworm`，Dockerfile 注释要求固定 digest，采用非 root（uid 10001）、只读根文件系统等加固。
3. **镜像扫描与准入**：Artifact Registry 存镜像 + Artifact Analysis 扫描；Terraform 变量 `enable_binary_authorization` 可在 GKE 启用 Binary Authorization（项目单例强制）；默认关闭以便在未建立签名流水线前不破坏部署，属于显式可选控制。
4. **依赖最小化与扫描**：
   - `transforms.py` 仅依赖标准库，单测无需安装流式依赖；
   - 生产依赖锁定版本：`apache-beam[gcp]==2.78.0`、`clickhouse-connect==1.14.0`、`google-cloud-pubsub==2.44.1`；
   - CI 执行 `pip-audit`（`make cve`）扫描 streaming 依赖；Producer 建议 `pip-compile --generate-hashes` 锁定。
5. **基础设施与模板门禁**：CI 运行单测（30 个）、`terraform fmt/validate`、`helm lint/template`（默认与 prod overlay）、镜像 tag/digest 检查。
6. **运行时加固**：非 root 运行、seccomp RuntimeDefault、NetworkPolicy 限制来源网段、私有节点与 ILB（无公网暴露）；不引入 Operator/CRD；自研 Helm 减少第三方模板依赖。

## 候选方案与权衡

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| 托管优先 + 官方镜像 + digest + 扫描 + CI 门禁 | 依赖少、可检测、可升级、成本低 | digest 更新需主动操作；扫描存在误报/漏报 | **采用** |
| 采用大量社区组件/Operator/自建中间件 | 功能现成 | CVE 面、补丁与升级负担大，反对本需求 | 不选 |
| 私有镜像仓库 + 自建扫描平台 | 完全可控、可定制策略 | 需运维仓库与扫描器、存储与高可用 | 组织已有时复用；否则用 Artifact Registry |

## 结果

### 正面

- 第三方运行组件仅 ClickHouse（官方镜像）与少量 Python 包；攻击面清晰。
- 镜像 digest 与 Terraform provider lock 提交后，构建/部署可复现。
- CI 把单测、依赖 CVE、模板/基础设施校验与镜像检查变成合并前门禁。

### 代价与风险 / 缓解

- 镜像 digest 固定需要定期主动升级：结合 Artifact Analysis 与安全公告巡检（`docs/security.md`）。
- Binary Authorization 默认关闭：需先建立签名/证明流水线；在此之前用扫描 + 人工评审控制。
- 扫描不覆盖运行时配置/CIS：可通过 GKE 安全基线巡检、CIS benchmark 补充。
- 公开环境无外网时无法 `make pin-images`：必须联网环境完成后提交 digest，`check-images.py` 会告警未固定。

## 重评触发条件

- 组织统一镜像仓库/签名/SBOM 要求；
- 需要强制准入（将 Binary Authorization 默认开启并接入证明）；
- 出现新的高危依赖 CVE，需要升级/替换组件并补充自动化扫描覆盖范围。

## 相关文件

- [.github/workflows/ci.yml](../../../.github/workflows/ci.yml)
- [scripts/pin-images.py](../../../scripts/pin-images.py)
- [scripts/check-images.py](../../../scripts/check-images.py)
- [pipelines/streaming/requirements.txt](../../../pipelines/streaming/requirements.txt)
- [examples/orders-realtime/producer/Dockerfile](../../../examples/orders-realtime/producer/Dockerfile)
- [docs/security.md](../../security.md)
