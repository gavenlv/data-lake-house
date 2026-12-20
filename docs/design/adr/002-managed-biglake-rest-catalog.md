# ADR-002：使用 BigLake 托管 Iceberg REST Catalog

- 状态：Accepted
- 日期：2026-12
- 关联：[02-technology-selection.md](../02-technology-selection.md) §3.2

## 背景

Iceberg 需要 catalog 管理表元数据、快照与文件清单。自建 Hive Metastore/Nessie 会引入额外服务、数据库与高可用运维，并增加补丁/CVE 责任；平台约束要求“托管优先、低成本、少值班”。同时需要与 GCP IAM、GCS 凭证集成，供 Dataproc Serverless 与未来其他引擎访问。

## 决策

使用 **BigLake Iceberg REST Catalog**：

- `bootstrap.sh` 创建 catalog `lakehouse`（`--catalog-type biglake`，`--credential-mode vended-credentials`，default location `gs://<bucket>/lakehouse`）；
- 计算端通过标准 Iceberg REST 协议接入：
  - URI：`https://biglake.googleapis.com/iceberg/v1/restcatalog`
  - warehouse：`bl://projects/<project>/catalogs/<catalog>`
  - `io-impl`：`org.apache.iceberg.gcp.gcs.GCSFileIO`
  - `header.x-goog-user-project=<project>`；
- 授权：`lakehouse-batch` 拥有 `roles/biglake.editor` 与桶 `objectAdmin`。

## 候选方案与权衡

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| BigLake REST Catalog | 托管零运维、GCP IAM/计费/凭证原生、标准 REST 协议 | 依赖 GCP；部分存储过程能力需实测 | **采用** |
| 自建 Hive Metastore | 生态成熟、完全可控 | 数据库 + Java 服务高可用与补丁运维，CVE 责任增加 | 不选 |
| Project Nessie / Polaris | 多团队分支/多租户能力强、可自建 | 需额外部署与存储，当前无多团队分支需求 | 备选演进 |
| AWS Glue Catalog | AWS 生态 | 非 GCP 架构 | 不选 |

## 结果

### 正面

- 无额外常驻服务与数据库；catalog 与 GCS 文件通过 `vended-credentials` 协同。
- 使用标准 Iceberg REST 客户端配置，迁移/多引擎接入成本低。

### 代价与风险 / 缓解

- GCP 锁定：通过开放文件格式与标准 REST 协议保留迁移路径。
- 功能依赖：`rewrite_data_files`/`expire_snapshots` 依赖 catalog 支持；作业失败非零退出并由 Workflow 暴露，可拆分/手动执行。
- 权限范围：`biglake.editor` 为项目级角色；生产多租户时可评估更细粒度/独立项目隔离。

## 重评触发条件

- 需要 Git-like 数据分支/发布流程或多团队隔离目录（评估 Nessie/Polaris/多 catalog）；
- 跨云统一 catalog 需求；
- BigLake 不支持核心维护存储过程且无法绕过，影响表长期健康。

## 相关文件

- [scripts/bootstrap.sh](../../../scripts/bootstrap.sh)
- [infra/orchestration.tf](../../../infra/orchestration.tf)（`batch_properties`）
- [infra/iam.tf](../../../infra/iam.tf)（`batch_biglake_editor`）
