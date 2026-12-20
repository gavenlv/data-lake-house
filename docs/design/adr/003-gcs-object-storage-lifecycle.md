# ADR-003：GCS + Parquet/Zstd + 生命周期分层

- 状态：Accepted
- 日期：2026-12
- 关联：[02-technology-selection.md](../02-technology-selection.md) §3.3、[04-reliability-scalability-cost.md](../04-reliability-scalability-cost.md)

## 背景

规模目标是 TB～PB 级湖存储且成本敏感；bronze 原始事件需长期留存以便审计与重放，但 30 天后的数据访问频率显著下降。数据需被 Dataflow、Dataproc Spark 与未来其他引擎直接读取，不能依赖常驻 HDFS 或块存储。

## 决策

- 单 GCS Bucket `<project>-lakehouse-<env>`，区域与计算一致（默认 `asia-east1`），`STANDARD` 起步；
- 安全基线：`uniform_bucket_level_access = true`、`public_access_prevention = enforced`、`force_destroy = false`、开启版本化；
- 前缀规划：`bronze/`（Parquet + Zstd）、`deadletter/`、`lakehouse/`（Iceberg warehouse）、`pipelines/`、`temp/`；
- 生命周期：
  - `bronze/` 30 天后转 Nearline、90 天后转 Coldline；
  - `temp/` 7 天后删除；
  - 非当前版本对象保留最近 3 个，超出删除。

## 候选方案与权衡

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| GCS + 生命周期 | 无限扩展、按量计费、冷热分层、与 Iceberg/GCP 原生集成 | 请求/取回费用需管理；冷层最低时长 | **采用** |
| HDFS on GCE/GKE | 可控、可本地计算 | 常驻节点+多副本成本高、扩容难、运维重 | 不选 |
| Persistent Disk / Filestore | 低延迟共享文件 | 容量/成本不适合 PB 级、跨引擎共享弱 | 不选 |
| 其他云对象存储 | 多云 | 跨云延迟/出口费、脱离 GCP 生态 | 不选 |

## 结果

### 正面

- 存储层近零运维；冷数据单价显著低于 Standard；
- Parquet + Zstd 压缩率高，bronze 原始事件日增被有效压缩（示例假设约 5–8GB/日/500 事件/秒量级，需以监控校准）；
- 版本化提供误删/误覆盖恢复能力，且通过非当前版本上限控制成本。

### 代价与风险 / 缓解

- 冷数据取回有最低存储时长与取回费用：bronze 冷层用于审计/回放而非频繁随机读；频繁回放需求出现时调整生命周期。
- 海量小文件导致请求费用与 Iceberg 元数据压力：60s 窗口落盘、快照合并、维护作业控制文件数。
- 版本化空间成本：保留 3 个非当前版本并通过生命周期自动清理。

## 重评触发条件

- 冷层取回成本/频率超过重新落盘或保留标准层；
- 跨云分析成为常态或合规要求数据驻留其他地域；
- 请求费用成为 GCS 账单主要组成部分（需优化文件大小/合并窗口）。

## 相关文件

- [infra/storage.tf](../../../infra/storage.tf)
- [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py)（Parquet/Zstd 写入）
