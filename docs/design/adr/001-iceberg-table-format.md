# ADR-001：采用 Apache Iceberg 作为开放表格式

- 状态：Accepted
- 日期：2026-12
- 关联：[02-technology-selection.md](../02-technology-selection.md) §3.1、[03-data-architecture.md](../03-data-architecture.md) §4.3

## 背景

平台需要在一个 GCS 桶中承载 TB～PB 级事件数据，支持：

- 增量批处理以 `event_id` 幂等更新（`MERGE`），上游重放/迟到不产生重复或回退；
- Schema 演进与隐藏分区（按事件时间 `days(ts)` 分区）；
- 历史快照/时间旅行用于回溯与误操作恢复；
- 多引擎开放读取（Spark 批处理、未来 BigQuery/Trino 等），避免绑定单一计算引擎；
- 控制小文件与元数据膨胀的运维手段。

## 决策

使用 **Apache Iceberg**（format-version 2，Parquet + Zstd）作为 silver/gold 表格式；Spark 通过 `iceberg-spark-runtime-4.0_2.13:1.10.1` 与 `iceberg-gcp-bundle:1.10.1` 接入，配合 BigLake REST Catalog（ADR-002）；每周执行 `rewrite_data_files`（binpack，目标 128MB）与 `expire_snapshots`（保留 7 天/至少 5 个快照）。

## 候选方案与权衡

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| Apache Iceberg | 开放规范、多引擎、快照与分区演进、MERGE 成熟、BigLake 托管支持 | 小文件/快照需维护；Spark runtime 与 jars 版本需匹配 | **采用** |
| Delta Lake | Databricks/Spark 生态强 | 多引擎与 GCP 托管目录支持相对弱于 Iceberg 组合 | 备选 |
| Apache Hudi | upsert/表服务完善 | 运维与表服务复杂、引擎覆盖窄 | 不选 |
| 纯 Parquet + Hive 分区 | 最简单 | 无原子提交/行级更新/快照/分区演进，并发与演进能力弱 | 仅用于 bronze 原始区 |

## 结果

### 正面

- 批处理幂等：`MERGE ... WHEN MATCHED AND source.ts >= target.ts` 与重跑安全。
- 回溯与恢复：快照保留 7 天、至少 5 个；误操作可回滚。
- 开放退出路径：物理文件为开放 Parquet + 标准元数据，未来可换引擎或 catalog。

### 代价与风险 / 缓解

- 小文件增长：流式 60s 窗口文件由每周维护合并；监控快照/文件数。
- 版本耦合：Iceberg jars 与 Dataproc runtime 2.3 绑定；升级前回归 `batch-run`/`gold-run`。
- REST catalog 存储过程支持度不确定：`iceberg_maintenance.py` 已注明失败处理；以 Workflow 日志观察并按需拆分步骤。

## 重评触发条件

- 主流引擎/生态全面转向其他开放表格式且 Iceberg 支持退化；
- 写入模式变为超高频单行点更新（需评估 Hudi/湖仓数据库）；
- 维护成本（小文件/快照）超出团队可承受范围且无法通过参数/调度缓解。

## 相关文件

- [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py)
- [pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py)
- [infra/variables.tf](../../../infra/variables.tf)（`iceberg_spark_runtime`、`iceberg_gcp_bundle`、保留策略变量）
