# ADR-006：ClickHouse 自研 Helm 部署在 GKE

- 状态：Accepted
- 日期：2026-12
- 关联：[02-technology-selection.md](../02-technology-selection.md) §3.7、[01-system-overview.md](../01-system-overview.md) §4

## 背景

实时服务层需要秒级高并发聚合查询与大吞吐批量写入，同时在 GCP 上保持成本可控。候选包括 BigQuery（Serverless 按扫描计费）、Druid、StarRocks/Doris、ClickHouse Cloud、自建 ClickHouse on VM 或 Kubernetes。团队要求：低 CVE 面、部署透明、可控制成本、避免引入重型 Operator/CRD 依赖。

## 决策

- 使用 ClickHouse OSS，官方镜像 `clickhouse/clickhouse-server:26.3` 与 `clickhouse/clickhouse-keeper:26.3`（生产通过 `make pin-images` 固定 digest）；
- 在 **GKE 专用节点池**（非 Spot、taint `workload=clickhouse:NoSchedule`、`n2-standard-4` 默认）上使用**自研轻量 Helm Chart** 部署：
  - StatefulSet：Server Pod 数 = `shards × replicas`，按 Pod ordinal 计算 `CH_SHARD`/`CH_REPLICA`（`shard = ordinal / replicas`，`replica = ordinal % replicas`）注入宏；
  - Keeper StatefulSet（默认 1 副本，生产 overlay 3 副本）+ headless Service；
  - Internal LoadBalancer Service（`:8123` HTTP、`:9000` native），不暴露公网；
  - `config.d`/`users.d` 合并配置；默认用户仅 `127.0.0.1`/`::1`；写入用户 `lakehouse` 与只读用户 `reader`（只读 profile），密码来自 K8s Secret `clickhouse-credentials`（同步自 Secret Manager）；
  - 指标 9363；生产 overlay 开启 `PodMonitoring`（GMP）、PDB `minAvailable: 2`、`loadBalancerSourceRanges: 10.0.0.0/8`、2 shard × 2 replica、500Gi/20Gi PVC。

## 候选方案与权衡

### 引擎选择

| 方案 | 查询性价比 | 写入/运维 | 结论 |
| --- | --- | --- | --- |
| ClickHouse | 列存+高压缩+聚合极快；自建成本可控 | 批量 insert 强；需治理副本/分片/Keeper | **采用** |
| BigQuery | 零运维、Serverless | 高并发小查询按扫描计费成本难控；点查/状态表不经济 | 补充（离线/联邦分析） |
| Druid | 实时 OLAP、预聚合 | 组件多（6+ 进程），运维重 | 不选 |
| StarRocks / Doris | MPP、JOIN 强 | GCP 集成少、需自建/商业版 | 备选 |
| OpenSearch | 检索强 | 分析聚合/存储成本高 | 不选 |
| ClickHouse Cloud | 全托管、自动扩缩/备份 | 数据出 VPC/成本模型不同、需互联评估 | 备选（无 DBA 团队时） |

### 部署形态选择

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| **自研 Helm Chart** | 无第三方 CRD/Operator 依赖；模板透明；精确控制 ordinal 映射、Keeper、PDB、PodMonitoring、NetworkPolicy | 无自动扩缩/rebalance/故障转移编排；扩容与升级需 Runbook | **采用（当前规模）** |
| ClickHouse Operator | 自动集群管理、扩缩/升级 | 引入 Operator 及其依赖/CVE/权限，需跟进版本 | 备选 |
| VM 手工部署 | 直接 | 漂移、缺少声明式与 K8s 自愈/PDB/NetworkPolicy | 不选 |
| ClickHouse Cloud | 零运维 | 成本/数据驻留/VPC 互联 | 备选 |

## 结果

### 正面

- 成本与资源可控：可精确选择机型、存储、分片/副本数；无第三方 Operator 供应链面。
- 生产高可用：2×2 副本 + 3 Keeper + PDB + 非 Spot 节点 + 拓扑分布 + 独立节点池。
- 安全默认：非 root、seccomp RuntimeDefault、Internal LB、NetworkPolicy、读写账号分离、密钥不落 values。

### 代价与风险 / 缓解

- 运维责任：副本延迟、parts 数、磁盘扩容、版本升级、故障转移均需 Runbook（见 `docs/operations.md`）；监控 PodMonitoring 与 `system.replicas/parts`。
- 无自动 rebalance/扩 shard：扩容需按文档执行并验证（分片键 `rand()` 下重分布影响需规划）。
- 单区域 zonal GKE：节点级故障由副本+PDB 承担；节点池最小数量需满足反亲和与滚动要求。
- 跨 shard 去重边界：见 ADR-007。

## 重评触发条件

- 集群节点/数据量超过几十节点，人工扩缩/升级/备份成本显著上升 → 评估 Operator / ClickHouse Cloud；
- 需要复杂 JOIN/事务/高并发点查 → 评估 StarRocks/Doris/BigQuery 或补充服务层；
- 团队具备 7×24 SRE 且需要多集群自动化运维 → 引入 Operator/GitOps。

## 相关文件

- [charts/clickhouse/values.yaml](../../../charts/clickhouse/values.yaml)
- [charts/clickhouse/values-prod.yaml](../../../charts/clickhouse/values-prod.yaml)
- [charts/clickhouse/templates/server.yaml](../../../charts/clickhouse/templates/server.yaml)
- [infra/gke.tf](../../../infra/gke.tf)
