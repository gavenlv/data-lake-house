# 生产运维手册

面向已按 `README.md` 部署完成的环境。所有命令假设已导出 `PROJECT_ID / REGION / ZONE / ENVIRONMENT / BUCKET` 并完成 `make kubeconfig`。

## 1. 日常巡检

```bash
# GKE / ClickHouse 状态
kubectl -n lakehouse get pods -o wide
kubectl -n lakehouse get pvc
helm status clickhouse -n lakehouse

# Dataflow 流式作业
gcloud dataflow jobs list --region="$REGION" --status=active

# 最近的批处理 / 维护执行
gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" --limit=5
gcloud dataproc batches list --region="$REGION" --limit=10
```

ClickHouse 关键健康查询（使用只读账号，避免误写）：

```sql
-- 复制健康：is_readonly 必须为 0，queue_size / absolute_delay 不应持续增长
SELECT database, table, is_readonly, queue_size, absolute_delay, total_replicas, active_replicas
FROM system.replicas;

-- 分区/分片文件数：单分区 part 数量持续升高说明需要检查合并或调整写入窗口
SELECT table, partition, count() AS parts, sum(rows) AS rows,
       formatReadableSize(sum(bytes_on_disk)) AS size
FROM system.parts
WHERE active
GROUP BY table, partition
ORDER BY parts DESC
LIMIT 20;

-- 最近的慢查询 / 失败查询
SELECT event_time, type, query_duration_ms, substring(query, 1, 120) AS query
FROM system.query_log
WHERE type != 'QueryStart' AND event_time > now() - INTERVAL 1 HOUR
ORDER BY query_duration_ms DESC
LIMIT 20;
```

## 2. 监控与告警

Terraform（`infra/monitoring.tf`）已创建两条 Cloud Monitoring 告警策略：

| 告警 | 条件 | 处置 |
| --- | --- | --- |
| events DLQ has messages | DLQ 订阅 `lakehouse-<env>-events-dlq-sub` 未确认消息数 > 0 | 见 §7.1 |
| stream subscription backlog high | 流式订阅未确认消息数 > `stream_backlog_alert_threshold` 持续 5 分钟 | 见 §7.4 |

把通知渠道 ID 写入 `infra/terraform.tfvars` 的 `alert_notification_channel_ids` 后 `make tf-apply` 才会真正发通知；也可在 Console 里直接绑定渠道。

**ClickHouse 指标**：Chart 在 9363 端口暴露 `/metrics`，生产 overlay 会创建 `PodMonitoring`（GKE Managed Service for Prometheus 抓取）。常用指标（GMP 会加前缀）：

- `ClickHouseProfileEvents_FailedInsertQuery`、`ClickHouseProfileEvents_FailedSelectQuery`（rate > 0 告警）
- `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay`（复制延迟，秒）
- `ClickHouseAsyncMetrics_MaxPartCountForPartition`（单分区 part 数，持续 > 300 需排查合并）
- `ClickHouseMetrics_Query`（当前并发查询数，配合 `max_concurrent_queries` 评估水位）

**Dataflow 指标**：在 Cloud Console → Dataflow → 作业页面关注 System Lag、Backlog、worker 数量与 `ClickHouseWriter` 步骤错误；也可在 Cloud Monitoring 中基于 Pub/Sub `num_undelivered_messages` 与 Dataflow 内置指标建看板。

**日志**：

```bash
# ClickHouse / Keeper 容器日志
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse"' --limit=50

# Dataflow worker 日志
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50

# 查看某个 Dataproc batch 的 driver 日志
gcloud dataproc batches describe <BATCH_ID> --region="$REGION"
```

## 3. 备份与恢复

数据按重要性分层，**GCS 中的 bronze Parquet 与 Iceberg 表是事实源，ClickHouse 是派生服务层**（90 天 TTL）：

| 层 | 位置 | 保护手段 | 恢复方式 |
| --- | --- | --- | --- |
| bronze 原始事件 | `gs://<bucket>/bronze/events/` | GCS 版本化 + 仅保留 3 个非当前版本 + 生命周期降冷 | 从对象版本恢复（`gcloud storage objects list --versions` / `gcloud storage cp` 指定 generation） |
| Iceberg silver | `gs://<bucket>/lakehouse/` + BigLake Metastore | Iceberg 快照 + `expire_snapshots` 保留最近 5 个 / 7 天 | 时间旅行查询或回滚：`SELECT * FROM lakehouse.silver.events VERSION AS OF <snapshot-id>`；`CALL lakehouse.system.rollback_to_snapshot(...)`（如目录支持） |
| ClickHouse 热数据 | `premium-rwo` PVC（StatefulSet 每 Pod 独立 PVC） | 多副本（生产）+ PDB | 从 bronze 重放回灌，或重建 PVC 后由副本同步补齐 |

- **GCS 对象误删**：开启版本化后，列出旧版本并复制回当前版本；生命周期只删除超过 3 个的非当前版本。
- **Iceberg 误删/写坏**：优先使用快照时间旅行确认数据；确认后再执行回滚或从 bronze 重跑 `bronze_to_iceberg.py`（`--lookback-hours` 调大可重算更久窗口）。
- **ClickHouse 节点丢失**：多副本场景下删除异常 PVC 并重启对应 Pod，ClickHouse 会从同 shard 的其他副本自动拉取数据；单副本开发环境直接重建并回灌。
- **ClickHouse 回灌思路**：ClickHouse 数据可由 bronze 完整重建。临时方案可通过 Dataflow 读取 `gs://<bucket>/bronze/events/`（有界读取）写入 ClickHouse，或使用 ClickHouse `s3` 表函数从 GCS（S3 互操作 HMAC）批量导入；回灌前建议将 `insert_distributed_sync` 临时关闭以提升吞吐。

## 4. 变更发布

### 4.1 基础设施（Terraform）

1. 生产启用远端 state：按 `infra/backend.tf.example` 创建 `backend.tf`，`make tf-init`（首次迁移加 `-migrate-state`）。
2. 变更走 PR：CI 跑 `terraform fmt/validate`、`helm lint`、单测与 CVE 门禁。
3. 发布：`make tf-plan` 人工审阅 → `make tf-apply`。生产 `deletion_protection = true`，销毁前需显式改为 `false`。
4. 节点升级在 `maintenance_window_start`（默认 UTC 18:00）窗口内由 GKE 自动滚动；ClickHouse 节点池 `max_unavailable=0, max_surge=1`，配合 PDB 保证副本在线。

### 4.2 ClickHouse（Helm）

```bash
# 1) 更新 values.yaml 的 tag 并锁定 digest
make pin-images
python scripts/check-images.py charts/clickhouse/values.yaml   # REQUIRE_DIGEST=1 可严格校验

# 2) 镜像扫描通过后再升级
helm upgrade clickhouse charts/clickhouse -n lakehouse \
  -f charts/clickhouse/values-prod.yaml \
  --set serviceAccount.gcpServiceAccount=lakehouse-clickhouse@${PROJECT_ID}.iam.gserviceaccount.com \
  --wait --timeout 15m

# 3) 回滚
helm rollback clickhouse -n lakehouse
```

StatefulSet 滚动更新按序号逐个替换 Pod；生产 overlay 的 PDB（`minAvailable: 2`）会阻止同时驱逐两个以上 server Pod。

### 4.3 流式管道（Dataflow）

```bash
# 兼容变更（拓扑不变）可原地更新，不中断消费
make stream-update

# 不兼容变更：drain 旧作业后重新提交（Pub/Sub 保留 7 天，期间消息不丢）
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs drain <JOB_ID> --region="$REGION"
make stream-deploy
```

由于 ClickHouse 使用 `ReplacingMergeTree` 且 bronze 写入由窗口命名，重放/短暂重复不会造成数据错误（极端情况下查询用 `FINAL` 去重）。

### 4.4 批处理与维护任务

```bash
make publish-batch      # 发布最新 PySpark 代码到 GCS
make batch-run          # 手动触发一次入湖（幂等，可重复执行）
make maintenance-run    # 手动触发一次 Iceberg 压缩 + 快照过期
```

定时调度由 Cloud Scheduler 触发：`batch_schedule`（默认每日 UTC 02:15）和 `weekly_maintenance_schedule`（默认周日 UTC 03:00）。

## 5. 密钥轮换

ClickHouse 读写账号密码分别存于 Secret Manager：`lakehouse-<env>-clickhouse-password`、`lakehouse-<env>-clickhouse-reader-password`。轮换写入账号密码（需短暂重启流式作业）：

```bash
# 1) 新增密码版本（不删除旧版本，便于回滚）
python -c 'import secrets; print(secrets.token_urlsafe(24), end="")' | \
  gcloud secrets versions add lakehouse-${ENVIRONMENT}-clickhouse-password --data-file=-

# 2) 同步 Kubernetes Secret
make secrets

# 3) 逐个重启 ClickHouse server Pod，使新密码生效
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse rollout status statefulset/clickhouse-server

# 4) 重启 Dataflow 作业，让 worker 重新读取最新密码
gcloud dataflow jobs drain <JOB_ID> --region="$REGION" && make stream-deploy
```

仅轮换只读账号密码时，更新对应 Secret 版本并执行 `make secrets` + 重启 `statefulset/clickhouse-server` 即可，不影响写入账号。轮换前确认新密码已生效，再禁用旧版本：`gcloud secrets versions disable <VERSION> --secret=...`。

## 6. 扩容与容量规划

- **ClickHouse 增加副本（HA/读并发）**：调大 `server.replicas`（如 2 → 3），Helm 升级后新 Pod 会从同 shard 副本自动同步；Keeper 建议 3 副本（生产 overlay 已配置）。
- **ClickHouse 增加 shard（写/查询并行）**：调大 `server.shards`，需相应扩容 `clickhouse` 节点池；`Distributed` 表使用 `rand()` 分发，新写入会落到新 shard，历史数据如需均衡需另做 reshard（新建表 + `INSERT SELECT` 或迁移工具），请预留维护窗口。DDL 通过 `ON CLUSTER` 自动下发到新 shard。
- **ClickHouse 存储扩容**：GKE CSI `premium-rwo` 支持在线扩容 PVC；同时调整 `server.storage` 与 PVC 实际容量保持一致。
- **流式吞吐**：调大 `STREAM_MAX_WORKERS`（`make stream-deploy STREAM_MAX_WORKERS=8`）与 worker 机型；ClickHouse 侧配合增加 shard。观察 Pub/Sub 积压与 Dataflow System Lag 做决策。
- **bronze 小文件**：流式每 60s 窗口每 shard 生成一个文件。数据量增大后优先保持默认窗口；通过每周 `iceberg_maintenance` 合并 silver 小文件。若 bronze 文件数量影响批处理读性能，可增大 `--bronze_window_seconds`（需重启/更新 Dataflow 作业）。
- **Iceberg 存储与元数据**：`iceberg_retain_days` / `iceberg_retain_last_snapshots` 控制快照保留；每周维护任务负责 `rewrite_data_files` 与 `expire_snapshots`。数据量到 TB 级后可缩短维护周期为每日或按表分区维护。
- **批量回看窗口**：`batch_lookback_hours` 默认 24；上游延迟明显时调大，代价是每次批处理扫描更多 bronze 文件。

## 7. 故障处理 Playbook

### 7.1 DLQ 告警

1. 查看 GCS 死信文件：`gcloud storage ls gs://$BUCKET/deadletter/events/ | tail`，再 `gcloud storage cat` 抽样，定位是 JSON 格式、必填字段、字段长度还是编码问题。
2. 查看 Pub/Sub DLQ 订阅确认是否有超过重试次数的消息：`gcloud pubsub subscriptions pull lakehouse-${ENVIRONMENT}-events-dlq-sub --limit=20 --auto-ack`（先 `--auto-ack` 前确认内容）。
3. 修复上游或解析规则后，将 DLQ 消息重新发布到 `lakehouse-<env>-events-raw` 主题完成回放；已确认无用的消息在抽样确认后 ack。

### 7.2 ClickHouse Pod 未就绪 / 写入失败

```bash
kubectl -n lakehouse get pods
kubectl -n lakehouse logs clickhouse-server-0 -c clickhouse --tail=200
kubectl -n lakehouse logs clickhouse-keeper-0 --tail=100
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client --user lakehouse --password "$PW" --query "SELECT * FROM system.zookeeper WHERE path='/clickhouse'"
```

- 先确认 Keeper 多数派存活（生产 3 副本至少 2 个 Ready）；Keeper 不可用时 server 会进入只读/不可写。
- 确认 PVC 处于 Bound 且磁盘未满；`system.replicas.is_readonly=1` 时查 `system.replication_queue` 与 Keeper 连通性。
- 重启单个异常 Pod：`kubectl -n lakehouse delete pod clickhouse-server-0`（等待就绪后再处理下一个）。
- 若因密码不一致导致探针失败：确认 `clickhouse-credentials` Secret 与 ClickHouse 实际密码一致（见 §5）。

### 7.3 Dataflow 作业失败 / 卡住

```bash
gcloud dataflow jobs list --region="$REGION"
gcloud dataflow jobs describe <JOB_ID> --region="$REGION" --full
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50
```

- 若 `ClickHouseWriter` 报连接失败：确认 `kubectl -n lakehouse get svc clickhouse` 的 Internal LB IP 已分配、`CLICKHOUSE_HOST` 与之匹配、Dataflow worker 与 GKE 在同一 VPC/子网；确认 `lakehouse` 密码 Secret 可被 `lakehouse-streaming` SA 读取（`roles/secretmanager.secretAccessor`）。
- 若作业处于 `Failed`：修复后 `make stream-deploy` 重新提交；Pub/Sub 保留期内消息不会丢失。
- 若卡在更新：返回非兼容变更，按 §4.3 drain + 重新提交。

### 7.4 订阅积压告警

1. 查看 Dataflow 作业 System Lag 与 worker 数量：若 worker 已达 `max_num_workers`，调大后 `stream-update` 或重新提交。
2. 查看 ClickHouse 是否写入变慢或不可用（§7.2）；必要时临时扩容 ClickHouse shard/节点。
3. 若上游突发流量，保留 Pub/Sub 积压并在流量回落后确认恢复；积压期间实时查询延迟会上升，但数据最终一致。

### 7.5 批处理 / 维护任务失败

```bash
gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" --limit=5
gcloud workflows executions describe <EXECUTION_ID> --workflow=lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION"
gcloud dataproc batches list --region="$REGION" --limit=10
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50
```

- `bronze_to_iceberg.py` 失败：MERGE 幂等，修复后直接 `make batch-run` 重跑；常见原因是 Iceberg jar 与 runtime 版本不匹配、BigLake catalog IAM 权限或 GCS 读权限不足。
- `iceberg_maintenance.py` 失败：确认 BigLake REST catalog 是否支持对应存储过程；如不支持 `rewrite_data_files`，可先保留 `expire_snapshots` 或拆分执行。

## 8. 成本管理

- 在 Billing 中为项目设置预算与告警（如月预算 80% 告警），重点关注 GKE 节点、Dataflow worker 小时数、GCS 存储与出口流量。
- 定期检查：`gcloud compute instances list`（节点数）、`gcloud dataflow jobs list --status=active`（是否有遗留作业）、GCS 各前缀容量。
- 降本手段：通用节点池 Spot；ClickHouse 单副本仅用于非生产；`bronze/` 生命周期已自动降冷；内部使用场景把 ClickHouse Service 改为 `ClusterIP` 可省去 Internal LB 费用；非生产环境用 `make tf-destroy` 销毁（数据桶不会删除）。
