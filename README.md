# Data Lakehouse on GCP

低成本、实时可查的混合架构 Lakehouse 可部署脚手架：**GCS + Iceberg（湖存储）**、**Pub/Sub + Dataflow（流处理）**、**ClickHouse on GKE（秒级实时服务层）**、**Dataproc Serverless PySpark（批处理）**、**BigLake Metastore Iceberg REST Catalog（托管元数据）**。

## 需求与设计对应

| 需求 | 设计 |
| --- | --- |
| 低成本 | 单可用区 GKE、通用节点池用 Spot、GCS 生命周期自动降冷（Nearline → Coldline）、批处理 Serverless 按需计费、ClickHouse 单副本起步可横向扩、无 Kafka/Hadoop 常驻集群 |
| 不引入有 CVE 的开源包 | 控制面全部用 GCP 托管服务；自托管面只有 ClickHouse 一个组件，官方镜像 + digest 锁定 + Artifact Analysis 扫描；Python 依赖精确锁定 + CI `pip-audit` 门禁；不引入任何第三方 Helm Chart |
| 支持 GCP 部署 | 全部基础设施由 Terraform 描述（VPC/NAT/GKE/GCS/Pub/Sub/IAM/Secret Manager/Artifact Registry/Workflows/Scheduler），集群内仅需一个自研 Helm Chart |
| 大规模数据 | bronze 区 Parquet + Zstd 直接沉淀在 GCS，Iceberg 表按天分区 + 快照，存储与计算分离，可扩到 PB 级；bronze 自动转冷存储 |
| 实时访问 | Pub/Sub → Dataflow → ClickHouse（4s 窗口 + 2s 缓冲聚合成批），写入即查；ReplacingMergeTree 保证 at-least-once 下的幂等 |

## 架构

```mermaid
flowchart LR
    P[业务事件] -->|publish| PS[Pub/Sub<br/>events-raw]
    PS -->|订阅| DF[Dataflow<br/>解析 / 分流]
    DF -->|60s 窗口 Parquet| GCS[(GCS 数据桶<br/>bronze / silver / gold)]
    DF -->|4s 窗口批量插入| CH[(ClickHouse on GKE<br/>Keeper + ReplicatedMergeTree)]
    DF -->|解析失败| DLQ[GCS deadletter]
    PS -.->|5 次失败| PSDLQ[Pub/Sub DLQ topic]
    SCH[Cloud Scheduler<br/>每日 UTC 02:15] --> WF[Cloud Workflows] --> DP[Dataproc Serverless<br/>PySpark]
    GCS -->|lookback 窗口读取| DP
    DP -->|MERGE INTO Iceberg| ICE[(Iceberg 表<br/>BigLake REST Catalog)]
    ICE --- GCS
    CH --> BI[BI / 应用查询]
    ICE --> CH
```

- **热路径（秒级）**：业务事件经 Pub/Sub 进入 Dataflow，Dataflow 同时写 bronze Parquet（持久化、供离线重算）与 ClickHouse（实时查询）。
- **批路径（每日/增量）**：Dataproc Serverless 读取最近 `lookback-hours` 内修改过的 bronze 文件，批内按 `event_id` 去重后 `MERGE INTO` Iceberg silver 表，幂等可重跑。
- **元数据**：使用 BigLake Metastore 的 Iceberg REST Catalog（`https://biglake.googleapis.com/iceberg/v1/restcatalog`），无自建 HMS/Postgres。
- **网络**：GKE 为私有节点 + Cloud NAT；ClickHouse 通过 GKE Internal LoadBalancer 暴露给同 VPC 的 Dataflow worker，公网不可达，并配有 NetworkPolicy 仅放行 `10.0.0.0/8` 与集群内组件。

## 目录结构

```
infra/                     Terraform：VPC/NAT、GKE（Dataplane V2/WI/私有节点）、GCS、Artifact Registry、
                           Pub/Sub、Secret Manager、最小权限 SA、Workflows + Scheduler
  workflows/daily_batch.yaml  Cloud Workflows：提交 Dataproc batch 并轮询状态
charts/clickhouse/         自研 Helm Chart：Keeper + ClickHouse 集群（加固安全上下文 / NetworkPolicy / PDB）
sql/clickhouse/001_init.sql ClickHouse 本地表 + Distributed 表 DDL
pipelines/streaming/       Dataflow（Apache Beam）：Pub/Sub → GCS Parquet + ClickHouse
pipelines/batch/           Dataproc Serverless（PySpark）：bronze → Iceberg silver MERGE
scripts/                   bootstrap.sh（catalog/密码/发布代码）、pin-images.py、check-images.py
tests/                     streaming 转换逻辑单元测试（标准库 unittest）
.github/workflows/ci.yml   单测 + pip-audit CVE 门禁 + terraform fmt + helm lint + 镜像检查
```

## 快速开始

前置：已安装并登录 `gcloud`（`gcloud auth login && gcloud auth application-default login`）、Terraform >= 1.6、Helm、kubectl、Python 3.12、`pip-audit`；在 GCP 项目上有 Owner 或等价权限。

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET=$PROJECT_ID-lakehouse-$ENVIRONMENT

# 0) 基础设施
make tf-apply

# 1) 创建 BigLake Iceberg catalog、生成 ClickHouse 密码版本、发布批处理代码
make bootstrap

# 2) （强烈建议）把官方镜像 digest 写回 values.yaml，并在 Artifact Analysis 中完成扫描
make pin-images
#   也可先把镜像同步到你的 Artifact Registry 再部署：
#   gcloud artifacts docker images ...（见下文「CVE 治理」）

# 3) 部署 ClickHouse（自动同步密码 Secret）
make helm-install

# 4) 初始化 ClickHouse 库表
make ddl

# 5) 提交 Dataflow 流式作业（本地需能 import apache-beam，见 requirements.txt）
python -m pip install -r pipelines/streaming/requirements.txt
make stream-deploy

# 6) 冒烟：发一条事件，数秒后应能在 ClickHouse 查到
make smoke
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client --user lakehouse \
  --password "$(gcloud secrets versions access latest --secret lakehouse-dev-clickhouse-password --project $PROJECT_ID)" \
  --query "SELECT event_id, event_type, ts, source FROM lakehouse.events FINAL ORDER BY ts DESC LIMIT 5"

# 7) 手动触发一次批处理（定时任务已由 Terraform 创建，每日 UTC 02:15 自动运行）
make batch-run
```

## 数据契约

Pub/Sub 消息体为 JSON（UTF-8）：

```json
{"event_id": "e-1", "event_type": "page_view", "ts": 1734652800123, "source": "web", "payload": {"url": "/home"}}
```

- `event_id`、`event_type`、`ts` 必填；`ts` 支持 epoch 秒、epoch 毫秒、ISO-8601（无时区按 UTC）。
- `payload` 任意 JSON，统一存为紧凑字符串（ClickHouse `String` / Iceberg `STRING`）。
- 解析失败的消息写入 `gs://<bucket>/deadletter/events/`，不会阻塞主链路。
- ClickHouse 表：`lakehouse.events_local`（`ReplicatedReplacingMergeTree`，按 `event_type, ts, event_id` 去重，90 天 TTL）与 `lakehouse.events`（`Distributed` 写入/查询入口）。
- Iceberg 表：`lakehouse.silver.events`，按 `days(ts)` 分区，format-version 2，Zstd Parquet。

## CVE 与供应链治理

1. **托管优先**：GKE 控制面、Pub/Sub、Dataflow、Dataproc Serverless、GCS、BigLake Metastore 由 Google 负责补丁，用户侧无包暴露面。
2. **最小自托管面**：仅 ClickHouse（官方 `clickhouse/clickhouse-server`、`clickhouse/clickhouse-keeper` 镜像），无 Kafka/Trino/Spark 常驻集群、无第三方 Chart 依赖。
3. **镜像治理**：`values.yaml` 中 `tag` + `digest` 双锁定（`make pin-images`），`scripts/check-images.py` 禁止 `:latest`，CI 中设 `REQUIRE_DIGEST=1` 可强制要求 digest；Artifact Registry + Artifact Analysis 自动扫描推送镜像。建议生产流程：`docker pull → tag 到 Artifact Registry → gcloud artifacts docker images scan → 仅通过扫码的 digest 部署`。
4. **容器加固**：非 root（uid 101）、`readOnlyRootFilesystem`、drop ALL capabilities、`seccompProfile: RuntimeDefault`、禁用 Keeper 的 SA token 自动挂载、K8s Secret 由 Secret Manager 同步且 chart 不落明文密码、ClickHouse 默认用户锁定为仅本机。
5. **依赖治理**：`pipelines/streaming/requirements.txt` 精确版本；CI `pip-audit` 作为门禁；Dataflow 依赖在提交时通过 `--requirements_file` 锁定；PySpark 侧仅使用 Iceberg 官方 jar（版本在 Terraform 变量中集中管理）。生产发布前可用 `pip-compile --generate-hashes` 生成哈希锁文件。
6. **IAM**：六个独立服务账号（nodes / streaming / batch / orchestrator / scheduler / clickhouse），按最小权限授予；ClickHouse 通过 Workload Identity 绑定 GSA，无静态密钥。

## 成本要点（默认 dev 配置）

- GKE：zonal 集群（单控制面管理费）+ 通用节点池 Spot `e2-standard-2` 1~3 台 + ClickHouse 专用节点池 `n2-standard-4` 1~3 台（非 Spot）。
- 存储：GCS STANDARD 起步，`bronze/` 30 天转 Nearline、90 天转 Coldline；版本化只保留最近 3 个非当前版本；`temp/` 7 天清理。ClickHouse 使用 `premium-rwo`（pd-ssd）PVC，Keeper 10Gi + Server 100Gi（单副本起步）。
- 无状态/按量：Dataflow 限制 `--max_num_workers=2`（`n1-standard-2`）；Dataproc Serverless 仅在每日批处理运行期间计费；BigLake Metastore 无固定费用。
- 可调低项：仅集群内访问时把 `server.service.type` 改为 `ClusterIP`（省去 Internal LB）；把 `keeper.replicas`/`server.replicas` 保持 1 用于开发；`general_spot=false` 可换取稳定性。

## 生产加固与扩容清单

- 生产规格：`server.shards=2`、`server.replicas=2`、`keeper.replicas=3`，开启 `server.podDisruptionBudget.enabled=true`；对应调大 ClickHouse 节点池。
- 收紧 `master_authorized_cidrs`、GKE `cluster_name`；把 Terraform state 迁移到 GCS 远端 backend（见 `infra/versions.tf` 注释）。
- ClickHouse 增加 TLS/PSC、把 `networkPolicy.allowedCidr` 收敛为实际子网网段；将镜像托管到 Artifact Registry 后通过 Binary Authorization 只允许已证明镜像。
- 数据规模增长后：ClickHouse 增加 shard；Dataflow 提高 `max_num_workers`；bronze 按小时/天做文件合并（可用同款 Dataproc Serverless 小任务）以控制小文件数量；Iceberg 表定期执行 `rewrite_data_files` / `expire_snapshots`。
- 如需要把 Iceberg silver/gold 回流到 ClickHouse，可让批任务在 MERGE 成功后通过 JDBC 写入 ClickHouse（或新增一条 Iceberg → ClickHouse 的批量导入任务）。

## 本地校验

```bash
make test     # 14 个 Python 单测
make lint     # terraform fmt -check、helm lint、镜像 tag/digest 检查
make cve      # pip-audit 扫描 streaming 依赖
```

已在本地通过：`terraform validate`（google provider 6.50.0）、`helm lint`、`helm template`（535 行渲染）、14 个单元测试、`scripts/check-images.py` 两种模式验证。
