# ADR-005：Dataproc Serverless 承担批处理与维护

- 状态：Accepted
- 日期：2026-12
- 关联：[02-technology-selection.md](../02-technology-selection.md) §3.6、[infra/orchestration.tf](../../../infra/orchestration.tf)

## 背景

离线链路包含三类短时 Spark 作业：

1. 每日 bronze Parquet → Iceberg silver 增量入湖（MERGE 幂等，lookback 24h）；
2. 每周 Iceberg 维护（`rewrite_data_files` 128MB、`expire_snapshots` 7 天/至少 5 个）；
3. 按需/每日 Gold 聚合（`orders_gold.py`，可指定 `GOLD_DATE` 回刷）。

这些作业每天仅运行数分钟到数十分钟，且要求兼容 PySpark + Iceberg 生态与 GCP IAM/GCS。团队不希望为短时任务维护常驻 Spark 集群。

## 决策

使用 **Dataproc Serverless（Spark runtime 2.3，对应 Spark 4.0 / Scala 2.13）** 提交 PySpark batch：

- 依赖通过 `runtimeConfig.properties` 注入：`org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1` 与 `org.apache.iceberg:iceberg-gcp-bundle:1.10.1`；
- 作业使用 BigLake REST catalog + `GCSFileIO` + `header.x-goog-user-project`；
- 运行身份 `lakehouse-batch`（`dataproc.worker`、`biglake.editor`、桶 `objectAdmin`）；
- 由通用 Cloud Workflows（ADR-008）提交并轮询，代码通过 `make publish-batch` 发布到 `gs://<bucket>/pipelines/`。

## 候选方案与权衡

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| Dataproc Serverless | 无集群运维、按 batch 计费、原生 Spark 4 + Iceberg jars、与 GCP IAM 集成 | 每次有冷启动；runtime 与 jar 版本需匹配；REST catalog 存储过程能力需实测 | **采用** |
| Dataproc 常驻集群 | 无冷启动、可控伸缩 | 空转成本、需管升级/伸缩/补丁；与短时负载不匹配 | 备选（长时作业多时） |
| BigQuery SQL | 全托管、SQL 强 | 不写 Iceberg（外部表能力不同）、复杂 MERGE/Spark 逻辑受限、扫描计费模型 | 不选 |
| Cloud Run Jobs + Spark 容器 | Serverless 弹性 | 自管 Spark 镜像与调优、冷启动/资源模型复杂 | 不选 |
| Spark on GKE | 与 ClickHouse 同集群 | 需资源治理与调度，可能干扰 ClickHouse 节点池 | 不选 |

## 结果

### 正面

- 空闲零成本；每日/每周作业按使用量付费，契合“低成本”约束；
- 标准 PySpark 代码可在其他 Spark 平台复用，退出成本低；
- 作业通过 `--table` 三段式校验与 MERGE 幂等保证重跑安全。

### 代价与风险 / 缓解

- 冷启动分钟级：不在关键秒级路径；调度提前并设置 SLO 完成时间。
- 版本耦合：Iceberg jars 与 runtime 匹配，升级需回归 `batch-run` / `gold-run`。
- 维护能力依赖 REST catalog：失败会显式暴露（Workflow 失败），可拆分步骤排查。
- 失败重试：Scheduler 重试 1 次（最大 300s），作业本身幂等，按需手动重跑。

## 重评触发条件

- 出现长时间/高并发常驻 Spark 负载（评估 Dataproc 集群或 Spark on GKE）；
- 批处理成本中冷启动/重复扫描占比过高（优化 lookback/分片/资源，或换平台）；
- BigLake REST catalog 无法支持关键存储过程且无法绕过。

## 相关文件

- [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py)
- [pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py)
- [examples/orders-realtime/pipelines/orders_gold.py](../../../examples/orders-realtime/pipelines/orders_gold.py)
- [infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)
