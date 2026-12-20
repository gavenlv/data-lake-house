# ClickHouse 生产实战：从零基础到专家（Data Lakehouse on GCP 专版）

> 这是一门**从零基础一路进阶到生产专家**的单一连贯课程，不是零散的模块合集。每一章都遵循「概念 → 内核原理 → 本仓库真实配置 → 动手实验 → 生产最佳实践」的节奏，所有示例都锚定在本仓库的 ClickHouse 部署（`charts/clickhouse/`、`sql/clickhouse/001_init.sql`、`pipelines/streaming/ingest.py`）上。
>
> - 对应组件：ClickHouse 26.3（`clickhouse/clickhouse-server` + `clickhouse/clickhouse-keeper`），Helm release 名 `clickhouse`，命名空间 `lakehouse`
> - 开发形态：1 shard × 1 replica + 1 Keeper（[`charts/clickhouse/values.yaml`](../../../charts/clickhouse/values.yaml)）
> - 生产形态：2 shard × 2 replica + 3 Keeper + PDB + PodMonitoring（[`charts/clickhouse/values-prod.yaml`](../../../charts/clickhouse/values-prod.yaml)）
> - 数据链路：Pub/Sub → Dataflow → ClickHouse（4s 窗口 + 2s 缓冲聚合成批 + `insert_distributed_sync=1`），`ReplicatedReplacingMergeTree` 在 at-least-once 投递下保证幂等

---

## 0. 课程导览

### 0.1 适合谁读、读完能做什么

| 角色 | 起点 | 学完后应具备的能力 |
| --- | --- | --- |
| 数据工程师 | 会 SQL，没接触过列存 | 独立设计 MergeTree 表、写物化视图、排查写入与 part 膨胀问题 |
| 平台 / SRE | 会 Kubernetes 与 Helm | 看懂并运维本仓库的 Keeper + ReplicatedMergeTree 集群，能处理复制延迟、Keeper 失联、滚动升级 |
| 后端 / 分析工程师 | 会用 ClickHouse 查数 | 能写出吃满主索引与分区裁剪的查询，判断 `FINAL` 代价，读懂 `EXPLAIN` 与 `system.query_log` |
| 安全 / 架构评审 | 关注合规与暴露面 | 能解释本仓库的认证、网络隔离、Secret 流转与遗留缺口（明文 ILB） |

### 0.2 前置条件

1. 已按 [README](../../../README.md) 完成 `make tf-apply`、`make bootstrap`、`make pin-images`、`make helm-install`、`make ddl`（或至少完成到 `make helm-install`，能 `kubectl -n lakehouse get pods`）。
2. 本地有 `gcloud`（已登录）、`kubectl`、`helm`、`jq`（可选）、`curl`。
3. 已导出环境变量（后续所有实验都复用）：

```bash
export PROJECT_ID="$(gcloud config get-value project | tr -d '\r')"
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET="${PROJECT_ID}-lakehouse-${ENVIRONMENT}"
export NAMESPACE=lakehouse

# 写入/运维账号密码（来自 Secret Manager）
export CH_WRITER_PW="$(gcloud secrets versions access latest \
  --secret lakehouse-${ENVIRONMENT}-clickhouse-password --project "$PROJECT_ID")"
# 只读账号密码（BI / 临时查询）
export CH_READER_PW="$(gcloud secrets versions access latest \
  --secret lakehouse-${ENVIRONMENT}-clickhouse-reader-password --project "$PROJECT_ID")"

# 在 clickhouse-server-0 内执行 SQL 的便捷函数（写入账号）
ch() {
  kubectl -n "$NAMESPACE" exec -i clickhouse-server-0 -- \
    clickhouse-client --user lakehouse --password "$CH_WRITER_PW" "$@"
}
# 只读账号函数
chr() {
  kubectl -n "$NAMESPACE" exec -i clickhouse-server-0 -- \
    clickhouse-client --user reader --password "$CH_READER_PW" "$@"
}
```

> 说明：`make ddl` 与 `ch` 都通过 Pod 内 `clickhouse-client` 的**原生协议 9000** 连接本机；Dataflow 则通过 Internal LoadBalancer 的 **HTTP 8123** 写入。两条路径都受本课程第 4 章讲解的 Service 与 NetworkPolicy 约束。

### 0.3 学习路径

```mermaid
flowchart LR
    A["第1章 基础<br/>列存 / 架构 / 类型 / SQL"] --> B["第2章 存储内核<br/>part / 索引 / merge / TTL"]
    B --> C["第3章 生产建模<br/>排序键 / 分区 / MV / FINAL"]
    C --> D["第4章 GKE 部署架构<br/>Keeper / StatefulSet / ILB"]
    D --> E["第5章 写入路径<br/>批量 / Distributed / 幂等"]
    E --> F["第6章 查询优化<br/>EXPLAIN / PREWHERE / JOIN"]
    F --> G["第7章 实时分析<br/>订单 GMV 看板"]
    G --> H["第8章 运维<br/>复制 / 合并 / 备份 / 告警"]
    H --> I["第9章 安全<br/>认证 / 密钥 / 网络"]
    I --> J["第10章 专家进阶<br/>管道 / 调度 / 容量规划"]
    J --> K["第11章 结业项目<br/>综合实战"]
```

建议节奏（约 5 周、每周 6–8 小时，实验占一半以上时间）：

```mermaid
gantt
    title ClickHouse 训练营推荐进度
    dateFormat  YYYY-MM-DD
    axisFormat  %m-%d
    section 基础与内核
    第1章 基础与实验1          :a1, 2026-01-05, 4d
    第2章 MergeTree 内核与实验2 :a2, after a1, 4d
    section 建模与部署
    第3章 数据建模与实验3      :b1, after a2, 4d
    第4章 GKE 部署架构与实验4  :b2, after b1, 5d
    section 写入与查询
    第5章 写入路径与实验5      :c1, after b2, 4d
    第6章 查询优化与实验6      :c2, after c1, 5d
    section 生产化
    第7章 GMV 看板与实验7      :d1, after c2, 3d
    第8章 运维与实验8          :d2, after d1, 4d
    第9章 安全与实验9          :d3, after d2, 3d
    section 专家与结业
    第10章 专家进阶            :e1, after d3, 4d
    第11章 结业项目            :e2, after e1, 5d
```

### 0.4 本仓库参数速查（课程中反复引用的事实）

| 事实 | 值 | 出处 |
| --- | --- | --- |
| ClickHouse 版本 | 26.3（`appVersion: "26.3"`） | [`Chart.yaml`](../../../charts/clickhouse/Chart.yaml) |
| 镜像 | `clickhouse/clickhouse-server:26.3`、`clickhouse/clickhouse-keeper:26.3`，可附加 digest | [`values.yaml`](../../../charts/clickhouse/values.yaml) |
| 开发规格 | 1 shard × 1 replica；Keeper 1；PVC 100Gi；CPU 1–3、内存 4–12Gi | [`values.yaml`](../../../charts/clickhouse/values.yaml) |
| 生产规格 | 2 shard × 2 replica = 4 Pod；Keeper 3（20Gi）；PVC 500Gi；CPU 2–6、内存 8–24Gi | [`values-prod.yaml`](../../../charts/clickhouse/values-prod.yaml) |
| 业务表 | `lakehouse.events_local`（`ReplicatedReplacingMergeTree(ingested_at)`）+ `lakehouse.events`（`Distributed ... rand()`） | [`001_init.sql`](../../../sql/clickhouse/001_init.sql) |
| 分区 / 排序 / TTL | `PARTITION BY toYYYYMM(ts)`；`ORDER BY (event_type, ts, event_id)`；`TTL toDateTime(ts) + INTERVAL 90 DAY DELETE`；`index_granularity = 8192` | [`001_init.sql`](../../../sql/clickhouse/001_init.sql) |
| 账号 | `lakehouse`（writer，default profile）、`reader`（`readonly=1`）；`default` 锁定 `127.0.0.1/::1` | [`configmap-server.yaml`](../../../charts/clickhouse/templates/configmap-server.yaml) |
| 密码流转 | Secret Manager → `make secrets` 生成 K8s Secret `clickhouse-credentials` → 容器环境变量 → XML `from_env` | [`Makefile`](../../../Makefile)、[`operations.md`](../../operations.md) §5 |
| 端口 | 8123 HTTP、9000 native、9009 inter-server 复制、9363 Prometheus `/metrics`、Keeper 9181/9234 | [`server.yaml`](../../../charts/clickhouse/templates/server.yaml)、[`keeper.yaml`](../../../charts/clickhouse/templates/keeper.yaml) |
| 网络 | Internal LoadBalancer Service `clickhouse`；NetworkPolicy 仅放行同实例组件与 `10.0.0.0/8`；生产 `loadBalancerSourceRanges: 10.0.0.0/8` | [`server.yaml`](../../../charts/clickhouse/templates/server.yaml)、[`networkpolicy.yaml`](../../../charts/clickhouse/templates/networkpolicy.yaml) |
| 身份 | KSA `lakehouse/clickhouse` 绑定 GSA `lakehouse-clickhouse@<project>.iam.gserviceaccount.com`（Workload Identity） | [`serviceaccount.yaml`](../../../charts/clickhouse/templates/serviceaccount.yaml)、[`iam.tf`](../../../infra/iam.tf) |
| 可观测 | 9363 `/metrics`；生产 overlay 启用 `PodMonitoring`（30s 间隔、10s 超时） | [`podmonitoring.yaml`](../../../charts/clickhouse/templates/podmonitoring.yaml) |

---

## 第 1 章 基础：OLAP、列式存储与 ClickHouse 架构

### 1.1 从行存到列存：为什么分析查询需要另一种存储

传统 OLTP 数据库（PostgreSQL、MySQL）按**行**组织数据：一行记录的所有列在磁盘上连续存放，适合「按主键读写单行、频繁更新」。分析查询却几乎总是反着来——扫描上亿行、只读其中几列、做聚合而不是点查。

```mermaid
flowchart TB
    subgraph ROW["行存：按行连续（OLTP）"]
        R1["行1: id,user,ts,amount,country"] --> R2["行2: id,user,ts,amount,country"] --> R3["行3: id,user,ts,amount,country"]
    end
    subgraph COL["列存：按列连续（OLAP / ClickHouse）"]
        C1["id 列：1,2,3,..."] --> C2["amount 列：99,120,..."] --> C3["country 列（LowCardinality 字典编码）"] --> C4["payload 列（仅命中时才读）"]
    end
    Q1["查询：SELECT country, sum(amount)<br/>WHERE ts >= ... GROUP BY country"] -.->|"行存需要读整行所有列"| ROW
    Q1 -.->|"列存只读 ts + country + amount"| COL
```

| 维度 | 行存（OLTP） | 列存（ClickHouse OLAP） |
| --- | --- | --- |
| 典型查询 | 主键点查、事务性更新 | 大范围扫描、聚合、分组、Top-N |
| I/O 放大 | 读一行所有列 | 只读涉及列（`payload` 不参与就不碰） |
| 压缩率 | 低（同行数据异构） | 高（同列同类型，冒号+字典/LZ4/ZSTD，通常 3–10×） |
| 索引 | B-Tree 精确到行 | 稀疏主索引精确到 8192 行的 granule，加跳数索引 |
| 更新/删除 | 原地更新 | 追加写入 + 后台合并；更新是异步重写（mutation） |
| 单条写入 | 友好 | 不友好（每次 INSERT 生成 part，必须批量写） |
| 并发点更新 | 高 | 低（不适合频繁 `UPDATE`/`DELETE`） |

**一句话结论**：ClickHouse 是为「**大批量追加写 + 宽范围聚合读**」而生的列式 OLAP 引擎。本仓库把它放在热路径服务层：事件 4 秒级可查、90 天 TTL、BI 用只读账号查询，而事实源留在 GCS bronze/Iceberg。

### 1.2 ClickHouse 架构：一个进程、两类角色、三层拓扑

ClickHouse 没有中心 Master（除 Keeper 协调元数据），每个 `clickhouse-server` 进程就是一个对等节点（node）。集群在逻辑上由 **shard（分片）** 与 **replica（副本）** 组成：shard 负责水平切分数据与并行查询，replica 负责同一 shard 内的高可用与读扩展；**ClickHouse Keeper** 负责复制元数据与分布式 DDL 的协调。

```mermaid
flowchart TB
    subgraph CLIENTS["客户端 / 上游"]
        DF["Dataflow worker<br/>HTTP 8123"]
        BI["BI / 临时查询<br/>reader 账号"]
        OPS["运维 / kubectl exec<br/>clickhouse-client native 9000"]
    end

    subgraph K8S["GKE 命名空间 lakehouse"]
        ILB["Service clickhouse<br/>Internal LoadBalancer"]
        HL["Service clickhouse-server-headless<br/>无头 DNS：pod-0..pod-N"]
        subgraph SHARD0["Shard 0"]
            S0R0["clickhouse-server-0<br/>replica 0"]
            S0R1["clickhouse-server-1<br/>replica 1"]
        end
        subgraph SHARD1["Shard 1（仅生产）"]
            S1R0["clickhouse-server-2<br/>replica 0"]
            S1R1["clickhouse-server-3<br/>replica 1"]
        end
        subgraph KEEPERS["Keeper 集群（Raft）"]
            K0["clickhouse-keeper-0"]
            K1["clickhouse-keeper-1"]
            K2["clickhouse-keeper-2"]
        end
    end

    DF --> ILB --> S0R0
    BI --> ILB
    ILB --> S1R0
    OPS --> S0R0
    S0R0 <-->|"复制数据 / 9009 inter-server"| S0R1
    S1R0 <-->|"复制数据 / 9009"| S1R1
    S0R0 -.->|"Keeper 协议 9181"| KEEPERS
    S0R1 -.-> KEEPERS
    S1R0 -.-> KEEPERS
    S1R1 -.-> KEEPERS
    S0R0 -.->|"Distributed 查询 / 9000"| S1R0
    HL -.-> S0R0
```

关键事实：

- **一个 server 进程**同时承担本地表存储、复制、分布式查询发起与接收、HTTP/native 接口、Prometheus 暴露。没有独立的路由层；`Distributed` 表所在的任意节点都会充当查询协调者。
- **shard 之间不复制数据**：每个 shard 有独立的复制组（如 `shard 0` 的 `server-0`/`server-1` 一组，`shard 1` 的 `server-2`/`server-3` 一组）。因此「2 shard × 2 replica」= 2 份数据分片 × 每份 2 副本 = 4 个 Pod。
- **Keeper 只存元数据**：表结构版本、复制日志、part 清单、DDL 任务队列，不存业务数据。
- **本仓库的写入入口是 `Distributed` 表 `lakehouse.events`**，本地表是 `lakehouse.events_local`。对 `events` 的 INSERT 会被分发到每个 shard 的一个副本，再由复制机制同步到同 shard 另一副本（`internal_replication=true`）。

### 1.3 什么时候选 ClickHouse，什么时候不选

| 适合 | 不适合 |
| --- | --- |
| 秒级实时分析看板、指标聚合、漏斗/留存、日志与事件检索 | 高频单行事务更新、强 ACID 多表事务（选 PostgreSQL/Spanner） |
| 写入吞吐高、只追加或可幂等重放的事件流 | 需要频繁按主键 `UPDATE`/`DELETE` 的业务库 |
| 宽表聚合扫描、大时间范围过滤 + 低基数维度分组 | 大量高并发点查（每查询只返回一行） |
| 数据可重算/可回灌（派生服务层） | 作为唯一事实源、不可重建的账本类数据 |
| 保留期有限、按时间过期（TTL） | 需要跨行强一致二级索引的随机检索（考虑 BigQuery/Bigtable/ES） |

在本仓库架构里，ClickHouse 的定位非常清晰：**派生、可重建、90 天 TTL 的实时服务层**；真相在 GCS bronze Parquet 与 Iceberg silver。这一定位决定了后面所有取舍（例如不追求 `FINAL` 之外的强去重、备份策略以「回灌」优先）。

### 1.4 数据类型速览：少花钱、少占内存、少出错

| 类型 | 用途 | 取值要点 |
| --- | --- | --- |
| `UInt8/16/32/64`、`Int8..64` | 计数、ID、枚举值 | 用能装下的最小宽度；`UInt64` 存无符号大 ID |
| `Float32/64` | 近似度量 | 金额**不要**用 Float，用 `Decimal(18, 2)` 或整数分 |
| `Decimal(P, S)` / `Decimal64(S)` | 金额、精确小数 | `Decimal(18, 2)` 足够多数 GMV 场景；注意聚合时的精度与溢出 |
| `String` | 变长文本、JSON 原文 | 本仓库 `payload` 用 `String` 存紧凑 JSON |
| `FixedString(N)` | 定长（UUID 二进制、哈希） | 不满足长度会报错；不用于变长文本 |
| `LowCardinality(String)` | 低基数维度（`event_type`、`source`、`country`） | 内部字典编码，显著降低内存与 I/O；基数过高（如 `event_id`）反而更差 |
| `Date` / `Date32` | 日期 | 分区表达式 `toYYYYMM(ts)` 返回 `UInt32`，不是 Date |
| `DateTime` / `DateTime64(3, 'UTC')` | 时间戳 | 本仓库 `ts`、`ingested_at` 为 `DateTime64(3, 'UTC')`，毫秒精度 |
| `Enum8/Enum16` | 固定枚举 | 增减枚举值需要 `ALTER`；维度值会演进时用 `LowCardinality(String)` 更灵活 |
| `Array(T)`、`Map(K,V)`、`Tuple(...)` | 数组/映射/元组 | 查询用 `arrayJoin`、`mapKeys`、点号访问 tuple |
| `Nullable(T)` | 允许 NULL | 单独存 null 标记列，查询与压缩都更贵；能用默认值就不要 Nullable |
| `AggregateFunction(...)` / `SimpleAggregateFunction(...)` | MV 中间状态 | 配 `-State` / `-Merge` 使用，是 AggregatingMergeTree 的核心 |
| `UUID`、`IPv4/IPv6` | 原生类型 | 分别 16/4/16 字节，比字符串省空间 |
| `JSON` | 结构化半/非结构化字段 | 25.3 起 OSS 生产可用；本仓库目前用 `String` + JSON 函数，见 3.6 |
| `Variant`、`Dynamic` | 多类型列 | 新特性，谨慎评估 |

### 1.5 SQL 方言基础：与标准 SQL 相同的地方与不同点

ClickHouse SQL 高度兼容标准 `SELECT`，但有几个 OLAP 风格的扩展，写熟之后表达力很强：

```sql
-- 1) 从系统表认识环境：版本、当前用户、集群拓扑
SELECT version() AS ver, currentUser() AS who, getSetting('max_threads') AS threads;
SELECT cluster, shard_num, replica_num, host_name, port
FROM system.clusters WHERE cluster = 'lakehouse' ORDER BY shard_num, replica_num;

-- 2) 探索函数：numbers() 生成序列
SELECT number, number * number AS sq FROM numbers(5);

-- 3) 数组展开：把一列数组变成多行
SELECT arrayJoin([1, 2, 2, 3]) AS x;           -- 输出 4 行
SELECT arrayJoin(splitByChar(',', 'a,b,c')) AS tag;

-- 4) 条件聚合与 -If 组合
SELECT count() AS total,
       countIf(event_type = 'purchase') AS purchases,
       sumIf(1, event_type = 'page_view') AS views
FROM lakehouse.events FINAL
WHERE ts >= now() - INTERVAL 1 HOUR;

-- 5) LIMIT BY：每个分组取前 N 行（类似 Top-N per group）
SELECT event_type, ts, event_id
FROM lakehouse.events FINAL
ORDER BY event_type, ts DESC
LIMIT 3 BY event_type;

-- 6) WITH 表达式与标量子查询
WITH toStartOfHour(now()) AS hour_start
SELECT count() FROM lakehouse.events FINAL WHERE ts >= hour_start;

-- 7) 输出格式：Vertical 适合宽表人工检查
SELECT * FROM system.settings LIMIT 5 FORMAT Vertical;

-- 8) 直接看某个 setting 的定义与当前值
SELECT name, value, default, description FROM system.settings WHERE name = 'max_threads';
```

**写入语法（基础）**：

```sql
-- 显式列名 + VALUES，适合少量测试数据
INSERT INTO lakehouse.events (event_id, event_type, ts, source, payload)
VALUES ('demo-1', 'smoke', now64(3), 'cli', '{"ok":true}');

-- 批量文件导入：JSONEachRow / CSV / Parquet
INSERT INTO lakehouse.events (event_id, event_type, ts, source, payload)
FORMAT JSONEachRow
{"event_id":"demo-2","event_type":"page_view","ts":"2026-01-05T08:00:00Z","source":"web","payload":"{\"url\":\"/home\"}"}
```

> ⚠️ 生产写入**绝不要**逐行 `INSERT VALUES`：每次 INSERT 都会生成新 part，见第 5 章「too many parts」。测试/实验里的小批量除外。

### Lab 1：连接、环境与 SQL 基础

**目标**：确认你能用读写两个账号访问，并读懂集群拓扑与关键 settings。

```bash
# 1) 查看 Pod、Service、PVC
kubectl -n lakehouse get pods -o wide
kubectl -n lakehouse get svc,pvc

# 2) 版本与拓扑
ch --query "SELECT version() AS ver, currentUser() AS who, timezone() AS tz"
ch --query "SELECT cluster, shard_num, replica_num, host_name, port FROM system.clusters WHERE cluster='lakehouse' ORDER BY shard_num, replica_num FORMAT PrettyCompact"

# 3) 用只读账号跑一条同样的查询，确认权限分离生效
chr --query "SELECT currentUser(), count() FROM lakehouse.events"

# 4) 探索数据库与表
ch --query "SHOW DATABASES"
ch --query "SHOW TABLES FROM lakehouse"
ch --query "SHOW CREATE TABLE lakehouse.events_local FORMAT Vertical"
```

**预期观察**：

- 开发环境 `system.clusters` 只有 1 个 shard、1 个 replica，`host_name` 是 `clickhouse-server-0.clickhouse-server-headless.lakehouse.svc.cluster.local`；生产 overlay 下会有 2 shard × 2 replica 共 4 行。
- `lakehouse.events` 是 `Distributed` 表，`lakehouse.events_local` 是 `ReplicatedReplacingMergeTree`。
- `chr` 用 `reader` 账号可以 `SELECT`，但执行 `INSERT` 会失败（Lab 9 验证）。

### 本篇官方参考

- 文档首页与 SQL 参考：[ClickHouse Docs](https://clickhouse.com/docs)、[SQL Reference](https://clickhouse.com/docs/sql-reference)
- 数据类型与格式：[数据类型总览](https://clickhouse.com/docs/sql-reference/data-types)、[Input/Output Formats](https://clickhouse.com/docs/sql-reference/formats)
- 架构与表引擎家族：[Table Engines](https://clickhouse.com/docs/engines/table-engines)、[MergeTree Family](https://clickhouse.com/docs/engines/table-engines/mergetree-family)
- SQL 语法与函数：[SQL Reference](https://clickhouse.com/docs/sql-reference)、[Input/Output Formats](https://clickhouse.com/docs/sql-reference/formats)

### 本章自测（先想再展开答案）

<details>
<summary>1. 为什么本仓库的 ClickHouse 用列存，而 transactional 订单系统用行存？</summary>

分析查询只读少数列、扫描大量行；列存按列连续存储，能跳过无关列并利用同列同类型获得高压缩率。行存读一行需要读整行所有列，适合事务与点查。
</details>

<details>
<summary>2. `lakehouse.events` 和 `lakehouse.events_local` 的区别是什么？数据实际存在哪张表？</summary>

`events` 是 `Distributed` 表，不存数据，只负责按 `rand()` 把 INSERT 分发到各 shard，并在查询时聚合各 shard 结果；`events_local` 是 `ReplicatedReplacingMergeTree` 本地表，数据存在每个 shard 的本地表里，并通过 Keeper 在同 shard 副本间复制。
</details>

<details>
<summary>3. 「2 shard × 2 replica」需要几个 ClickHouse Pod？共有几份数据？</summary>

4 个 Pod（`server-0..3`）。2 个 shard 各存一部分数据，每个 shard 内有 2 个副本，所以每份数据有 2 份物理拷贝，全量数据被水平切成 2 片。
</details>

<details>
<summary>4. 为什么 `event_type`、`source` 用 `LowCardinality(String)`，而 `event_id` 不用？</summary>

`LowCardinality` 对低基数（去重后取值很少）列做字典编码，内存和 I/O 收益大；`event_id` 基数接近行数、几乎每个值都不同，字典本身会成为额外开销，而且作为排序键需要保持原始字符串比较语义。
</details>

---

## 第 2 章 MergeTree 存储内核：part、分区、稀疏索引与合并

> 这一章是整门课的地基。理解「一次 INSERT 在磁盘上生成了什么」以及「后台 merge 如何改变它」，你就能自己诊断 90% 的 ClickHouse 写入与查询问题。

### 2.1 一次 INSERT 在磁盘上生成什么：Part 的解剖

MergeTree **不做原地更新**。每次 INSERT（或一次原子批）会为它触及的每个**分区**写出一批新的不可变数据文件，称为一个 **part**。part 的目录名形如 `202601_1_1_0`：`202601` 是分区 ID，`1_1_0` 是最小/最大块号与合并层级（`0` 表示由插入产生，合并后会递增）。

```text
/var/lib/clickhouse/store/<uuid-of-table>/
├── 202601_1_1_0/                    # part：2026-01 分区，第 1 个插入块，level 0
│   ├── columns.txt                  # 列清单与类型
│   ├── count.txt                    # 行数
│   ├── metadata_version.txt
│   ├── primary.idx                  # 稀疏主索引：每 8192 行一个键值（index_granularity=8192）
│   ├── partition.dat  minmax_idx.dat
│   ├── serialization.json
│   ├── event_type.bin  event_type.mrk2   # 列数据 + granule 偏移（marks）
│   ├── ts.bin          ts.mrk2
│   ├── event_id.bin    event_id.mrk2
│   ├── payload.bin     payload.mrk2
│   ├── source.bin      source.mrk2
│   ├── ingested_at.bin ingested_at.mrk2
│   └── checksums.txt                # 每个文件的校验和
├── 202601_1_1_1/                    # 合并后的新 part（level 1）
└── detached/  format_schemas/
```

```mermaid
flowchart LR
    subgraph PART["一个 Part（列存 + 稀疏索引）"]
        PI["primary.idx<br/>每 8192 行 1 个键"]
        subgraph COLBIN["按列存储的文件"]
            EB["event_type.bin<br/>+ .mrk2"]
            TB["ts.bin<br/>+ .mrk2"]
            IB["event_id.bin<br/>+ .mrk2"]
            PB["payload.bin<br/>+ .mrk2"]
        end
        GR["granule = 8192 行<br/>读一个 granule：由 mark 给出<br/>每列的字节偏移"]
        PI --> GR --> COLBIN
    end
    Q["查询 WHERE event_type='purchase'<br/>AND ts BETWEEN ..."] -->|"1. 在 primary.idx 二分定位候选 granule"| PI
    Q -->|"2. 按 mark 读取仅命中 granule 的<br/>event_type / ts / 其他需要的列"| COLBIN
```

关键概念：

| 术语 | 含义 | 本仓库取值 |
| --- | --- | --- |
| **Part** | 不可变的物理存储单元，包含若干列文件与元数据 | 一次 Dataflow 批量插入、落在同一月分区 → 1 个 part |
| **Partition** | 逻辑分区，同分区内才可能在 merge 时互相去重/聚合；不同分区永不合并 | `toYYYYMM(ts)`，按月 |
| **Granule** | 读取的最小索引粒度（行组），不是物理文件 | `index_granularity = 8192` 行 |
| **Primary index** | 稀疏索引，每个 granule 取排序键的第一个值（或某行） | `ORDER BY (event_type, ts, event_id)` |
| **Mark file (`.mrk2`)** | 记录每个 granule 在 `.bin` 列文件中的偏移与压缩块位置 | 每列一个，配合压缩块读取 |
| **Part level** | merge 层级：插入=0，合并后 +1；用于合并调度 | `1_1_0`、`2_2_1`、`1_4_2` |

> **稀疏索引的理解要点**：ClickHouse 不会为每行建索引，而是每 8192 行记一个「地标」。因此查询先通过 `primary.idx` 锁定一组候选 granule，再顺序扫描这些 granule 内部的行。索引非常小（百万行仅 ~122 个键），可常驻内存——这就是它在百亿行表上依然毫秒级定位的原因。

### 2.2 分区、granule 与索引的关系

```mermaid
flowchart TB
    T["表 events_local<br/>ORDER BY (event_type, ts, event_id)"] --> P1["分区 202512（按 toYYYYMM(ts)）"]
    T --> P2["分区 202601"]
    T --> P3["分区 202602"]
    P2 --> A["Part A (level 0)<br/>granules 0..9"]
    P2 --> B["Part B (level 0)<br/>granules 0..4"]
    P2 --> C["Part C (level 1, 由 A1+A2 合并)<br/>granules 0..11"]
    A --> G["granule 内部：8192 行，按排序键有序<br/>primary.idx 只记每个 granule 的首行键"]
```

要记住三条**硬规则**：

1. **排序键（ORDER BY）决定 part 内数据的物理顺序**，也决定稀疏索引；`PRIMARY KEY` 只是排序键的前缀（见 3.1）。
2. **分区裁剪发生在读之前**：`WHERE ts >= '2026-02-01'` 这类谓词如果能被分区表达式匹配，整月分区直接不读。
3. **分区是合并与去重的边界**：`ReplacingMergeTree` 只会在参与同一次 merge 的 part 之间去重；**跨分区不会合并**，所以同一排序键若落在不同月份分区，永远不会被 merge 去重（本仓库 `event_type, ts, event_id` 里 `ts` 相同才同键，正常情况下同一事件同 `ts`，自然落在同一月分区）。

### 2.3 Merge：后台合并过程

Merge 是 MergeTree 名字的由来：后台线程不断挑选同一分区内的一组 part，合并成一个更大的有序 part，同时完成去重（Replacing）、聚合（Aggregating/Summing）与 TTL 过期清理。

```mermaid
flowchart TD
    I1["INSERT 批次 1<br/>→ part 202601_1_1_0"] --> M{"后台 merge 调度器<br/>选择同分区 part 集合"}
    I2["INSERT 批次 2<br/>→ part 202601_2_2_0"] --> M
    I3["INSERT 批次 3<br/>→ part 202601_3_3_0"] --> M
    M -->|"合并 1+2 → 202601_1_2_1"| M1["读取各列、归并排序<br/>应用引擎语义（去重/聚合/TTL）<br/>写出新 part，删除旧 part"]
    M1 --> M2["新 part 202601_1_2_1（level 1）"]
    M2 --> M3{"继续合并"}
    I4["INSERT 批次 4"] --> M3
    M3 -->|"1+4 全合并 → 202601_1_4_2"| M4["最终形态：分区内 1 个 part<br/>（暂态；之后新写入还会产生新 part）"]
    M1 -.->|"合并期间 SELECT 同时读旧 part + 新写入 part"| Q["查询始终看到一致的活跃 part 集合"]
```

**合并的关键工程特性**：

- **合并是后台、异步、不可预测的**。SELECT 不会等 merge；这也意味着 `ReplacingMergeTree` 的去重只是最终一致（eventual），查询时要精确结果必须配合 `FINAL` 或 `argMax`（见 3.8）。
- **合并会消耗 I/O 与 CPU**，并且需要临时磁盘空间（新 part 写完才删旧 part）。生产环境不要让单分区 part 数长期居高（告警线 `MaxPartCountForPartition > 300`）。
- **每次 merge 后 part level 递增**，用于避免「小 part 无限次被合并」。也可以通过 `OPTIMIZE TABLE ... FINAL` 手动触发分区内合并（会重写数据，生产慎用）。
- **两级合并策略**（`min_bytes_for_wide_part`、`max_bytes_to_merge_at_max_space_in_pool` 等 MergeTree settings）控制「小 part 用紧凑格式、合并到一定大小后不再无限合并」。

```mermaid
stateDiagram-v2
    [*] --> Active: INSERT 写出 part（level 0）
    Active --> Active: SELECT 读取（part 不可变）
    Active --> Merging: merge 调度器选中
    Merging --> Active: 新 part 提交（level + 1），旧 part 删除
    Active --> Outdated: 被合并 / 被 DROP PARTITION / TTL 过期
    Outdated --> [*]: 延迟清理（old_parts_lifetime）
    Active --> Detached: 检测损坏 / 手动 DETACH
    Detached --> [*]: 人工处理
```

### 2.4 MergeTree 家族：用引擎语义表达「更新 / 聚合 / 状态」

| 引擎 | 合并时做什么 | 典型场景 | 注意 |
| --- | --- | --- | --- |
| `MergeTree` | 只归并，不去重 | 日志、明细事件（可重放） | 无幂等语义 |
| `ReplicatedMergeTree` | 同上 + Keeper 复制 | 高可用明细表 | 生产首选形态 |
| `ReplacingMergeTree([ver])` | 相同排序键只保留 `ver` 最大（或最后插入）的行 | **本仓库 `events_local`**：at-least-once 幂等 | 只在 merge 时去重；精确查询要 `FINAL`；`OPTIMIZE FINAL` 代价高 |
| `ReplacingMergeTree(ver, is_deleted)` | 同上，另支持逻辑删除标记 | 需要「删除即插入墓碑」的 CDC | 删除行真正清除需 `OPTIMIZE ... FINAL CLEANUP` / 清理配置 |
| `SummingMergeTree([cols])` | 相同排序键的非维度列求和 | 计数器、累计指标日聚合 | 只能处理可加指标；求和列类型要够宽 |
| `AggregatingMergeTree` | 相同排序键合并 `AggregateFunction` 状态（`-Merge`） | **物化视图目标表**：去重计数、平均值、漏斗、分位数 | 列类型必须是 `AggregateFunction`/`SimpleAggregateFunction`，查询用 `-MergeState`/`-Merge` |
| `CollapsingMergeTree(sign)` | 按 `sign` (+1/-1) 抵消旧行 | 可撤销的更新流 | 要求严格顺序配对，乱序会算错；更推荐 `ReplacingMergeTree` 或 `VersionedCollapsingMergeTree` |
| `CoalescingMergeTree` | 合并时按列取最后一个非默认值 | 稀疏更新（宽表补列） | 新引擎，评估成熟度后再用 |
| `GraphiteMergeTree` | 按规则做时间序列 rollup | 监控指标 | 本仓库未用 |

**本仓库的引擎实例**（[`001_init.sql`](../../../sql/clickhouse/001_init.sql)）：

```sql
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/lakehouse/events_local',  -- Keeper 路径，{shard} 来自 macros
    '{replica}',                                          -- 副本名，来自 macros
    ingested_at                                           -- 版本列：保留最大 ingested_at
)
PARTITION BY toYYYYMM(ts)
ORDER BY (event_type, ts, event_id)
TTL toDateTime(ts) + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192;
```

这里 `ingested_at DEFAULT now64(3)` 作为版本列的意义：同一条事件被重复投递时，后写入的行拥有更新的 `ingested_at`，merge 时保留最新摄入的那条；若同一条事件两次投递的 `ingested_at` 恰好相同，Replacing 规则退化为「保留最后插入的行」，同样正确。

### 2.5 TTL：让数据自动过期

```sql
-- 本仓库：按事件时间 90 天后整行删除
TTL toDateTime(ts) + INTERVAL 90 DAY DELETE
```

- `toDateTime(ts)` 把 `DateTime64(3,'UTC')` 转为 `DateTime`（秒精度）再参与 TTL 比较，足够「天」级保留策略。
- TTL 在**合并**时应用，或由后台 TTL merge 任务周期性执行；不是秒级精确删除。需要立即验证时用 `OPTIMIZE TABLE ... FINAL` 或 `ALTER TABLE ... MATERIALIZE TTL`（本仓库未提供 `materialize_ttl_after_modify`，默认 `ALTER` TTL 后会对已有分区做 materialize 标记）。
- 更省空间的做法是 `TTL ... TO DISK 'cold'` 分层存储（见 10.7），或 `TTL ... GROUP BY ... SET ...` 做 rollup。
- TTL 与分区配合：按月分区 + 90 天 TTL 移除整个过期分区时，实际是整分区删除，代价远小于逐行重写。

### 2.6 数据跳过索引（Data Skipping Indexes）

主索引只对**排序键前缀**有效；对非排序键列（例如 `payload` 里的某字段、`source`）需要额外的**跳数索引**，粒度仍是 granule（`GRANULARITY` 块）：

| 类型 | 适用 | 例子 |
| --- | --- | --- |
| `minmax` | 数值/时间范围 | `INDEX idx_amount amount TYPE minmax GRANULARITY 1` |
| `set(N)` | 低基数字符串/整数等值过滤 | `INDEX idx_source source TYPE set(16) GRANULARITY 1` |
| `bloom_filter([fpp])` | 高基数等值过滤 | 按 `order_id` 查找 |
| `ngrambf_v1` / `tokenbf_v1` | 文本子串/分词搜索 | payload 内 URL 或消息关键词 |
| `ngrambf_v1` 全文变体 / 倒排文本索引 | 全文检索 | 见 10.10 新特性 |

```sql
-- 在已有表上追加跳数索引（Replicated 表需 ON CLUSTER 或逐副本执行）
ALTER TABLE lakehouse.events_local ON CLUSTER lakehouse
  ADD INDEX IF NOT EXISTS idx_source_set source TYPE set(16) GRANULARITY 1;
ALTER TABLE lakehouse.events_local ON CLUSTER lakehouse
  MATERIALIZE INDEX idx_source_set;   -- 回填已有 part
```

> 注意：跳数索引只在「过滤后能跳过足够多 granule」时才有收益，且会增加写入与合并成本。`EXPLAIN indexes = 1` 可以直接看到每个索引跳过了多少 granule（见 6.3）。

### 2.7 Projections：表级「物化索引/物化汇总」

Projection 是表的隐藏副本，可按不同排序键存储或存预聚合结果，查询无需改写即可被优化器自动选用。它和物化视图（独立的表）不同，见 10.5 的对比。本仓库未使用 projection；了解它有助于你在「单表多访问路径」与「多表 MV」之间做选择。

```sql
ALTER TABLE training.orders_lab
  ADD PROJECTION p_country (SELECT country, sum(amount) GROUP BY country);
ALTER TABLE training.orders_lab MATERIALIZE PROJECTION p_country;
```

### Lab 2：观察 part、手动合并、验证 TTL

```bash
# 1) 创建实验库（ON CLUSTER 会下发到所有节点）
ch --multiquery --query "
CREATE DATABASE IF NOT EXISTS training ON CLUSTER lakehouse;
CREATE TABLE IF NOT EXISTS training.parts_lab ON CLUSTER lakehouse
(
  id UInt64,
  ts DateTime64(3, 'UTC'),
  kind LowCardinality(String),
  val UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (kind, ts, id)
TTL toDateTime(ts) + INTERVAL 1 DAY DELETE
SETTINGS index_granularity = 8192;"

# 2) 分 3 次 INSERT，每次 1000 行，观察 part 数量
ch --query "INSERT INTO training.parts_lab SELECT number, now64(3), 'a', number FROM numbers(1000)"
ch --query "INSERT INTO training.parts_lab SELECT number+1000, now64(3), 'b', number FROM numbers(1000)"
ch --query "INSERT INTO training.parts_lab SELECT number+2000, now64(3), 'c', number FROM numbers(1000)"
ch --query "SELECT partition, name, level, rows, formatReadableSize(bytes_on_disk) AS size
            FROM system.parts WHERE database='training' AND table='parts_lab' AND active ORDER BY name"

# 3) 手动合并并再次观察
ch --query "OPTIMIZE TABLE training.parts_lab FINAL"
ch --query "SELECT name, level, rows FROM system.parts WHERE database='training' AND table='parts_lab' AND active ORDER BY name"

# 4) 验证 TTL：插入一条 2 天前的事件，强制 TTL 合并后应消失
ch --query "INSERT INTO training.parts_lab VALUES (999999, now64(3) - INTERVAL 2 DAY, 'old', 1)"
ch --query "SELECT count() FROM training.parts_lab WHERE id = 999999"          -- 仍可见（未合并前）
ch --query "OPTIMIZE TABLE training.parts_lab FINAL"
ch --query "SELECT count() FROM training.parts_lab WHERE id = 999999"          -- 0
```

**预期观察**：3 次 INSERT 产生 3 个 level 0 的 part，名称形如 `202601_1_1_0`、`202601_2_2_0`、`202601_3_3_0`；`OPTIMIZE FINAL` 后变成 1 个 level 2 的 part（例如 `202601_1_3_2`），行数 3000；TTL 验证中旧行在一次 `OPTIMIZE FINAL` 后被删除。同时可查看 `system.part_log` 看到 `NewPart`/`MergeParts` 事件。

### 本篇官方参考

- MergeTree 引擎与稀疏索引：[MergeTree engine](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree)、[Sparse primary indexes 指南](https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes)
- 引擎家族：[ReplacingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree)、[SummingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/summingmergetree)、[AggregatingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree)、[CollapsingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/collapsingmergetree)
- TTL：[ALTER TTL](https://clickhouse.com/docs/sql-reference/statements/alter/ttl)、[Manage Data with TTL 指南](https://clickhouse.com/docs/guides/developer/ttl)
- Projection：[Projections](https://clickhouse.com/docs/sql-reference/statements/alter/projection)
- 系统表：[part_log](https://clickhouse.com/docs/operations/system-tables/part_log)、[parts](https://clickhouse.com/docs/operations/system-tables/parts)

### 本章自测

<details>
<summary>1. 一次 INSERT 写入 5000 行，属于 202601 分区，会生成几个 part？如果分两次 INSERT 呢？</summary>

一次 INSERT 对每个触及的分区生成一个 part，所以第一次 1 个 level 0 part；两次 INSERT 生成 2 个 part，后续由后台 merge 合并。
</details>

<details>
<summary>2. 为什么 ReplacingMergeTree 不能保证「查询时一定没有重复」？</summary>

去重只发生在 merge 时；merge 是后台异步的，新插入的重复行在被合并之前一直存在，所以需要 `FINAL`、`argMax` 或 `OPTIMIZE` 等手段在查询时去重。
</details>

<details>
<summary>3. `index_granularity = 8192` 对查询意味着什么？</summary>

主索引每 8192 行记录一个键；查询先二分定位到候选 granule 区间，再在 granule 内逐行过滤。粒度越大索引越小但读取的冗余行越多；默认 8192 是通用折中，极窄范围点查可考虑更小（需权衡索引内存）。
</details>

<details>
<summary>4. TTL 是精确到秒删除吗？</summary>

不是。TTL 在 merge / TTL 合并任务中执行，延迟取决于合并调度；分区整月过期时通常直接 DROP PARTITION，代价低；要立即生效需 `OPTIMIZE ... FINAL` 或 `ALTER TABLE ... MATERIALIZE TTL`。
</details>

<details>
<summary>5. 跳数索引能替代排序键吗？</summary>

不能。跳数索引只做 granule 级「整块跳过」判断，粒度比排序键粗、还有额外写入与存储开销；排序键决定物理有序性，是性能第一要素。跳数索引用于排序键之外的辅助谓词。
</details>

---

## 第 3 章 生产数据建模：排序键、分区、类型、物化视图与去重

> 建模决定性能上限。查询优化只能在建模正确的表上「锦上添花」；排序键选错，再多的跳数索引和参数调优也救不回来。

### 3.1 ORDER BY 与 PRIMARY KEY：99% 的表不需要显式写 PRIMARY KEY

在 MergeTree 中：

- `ORDER BY` 定义 **排序键（sorting key）**：决定 part 内数据的物理顺序，也是稀疏主索引的依据。
- `PRIMARY KEY`（可省略）若显式指定，**必须是排序键的前缀**；省略时 `PRIMARY KEY = ORDER BY`。它的主要作用是「让主索引比完整排序键更短」，从而常驻内存，同时要求查询必须按排序键的**最左前缀**过滤。
- **没有**传统数据库那种「唯一约束」；主键只是加速结构，不阻止重复。去重语义由 `ReplacingMergeTree` 的 `ORDER BY` 决定（不是 `PRIMARY KEY`）。

```sql
-- 常用形态（本仓库）：不显式写 PRIMARY KEY，主索引 = ORDER BY 全键
ORDER BY (event_type, ts, event_id)

-- 若你有一个很长的排序键、但想缩小主索引，可以：
ORDER BY (tenant_id, ts, event_type, event_id, source)
PRIMARY KEY (tenant_id, ts)   -- 主索引只记 tenant_id + ts
```

最左前缀规则示例（对 `ORDER BY (event_type, ts, event_id)`）：

| WHERE 条件 | 主索引能否使用 | 说明 |
| --- | --- | --- |
| `event_type = 'purchase'` | ✅ 定位 | 用第一列做二分 |
| `event_type = 'purchase' AND ts >= ...` | ✅ 定位到区间 | 前两列 |
| `event_type = 'purchase' AND ts >= ... AND event_id = 'e-1'` | ✅ 精确定位 | 全键 |
| `event_type IN ('purchase','refund') AND ts >= ...` | ✅ 多区间 | IN 展开为多个前缀范围 |
| `ts >= now() - INTERVAL 15 MINUTE`（不带 event_type） | ❌ 只靠分区裁剪 | 无法用主索引；本月分区内全扫相关列 |
| `event_id = 'e-1'` | ❌ 全扫 + 需跳数索引/字典 | 排序列末位，缺少前面列 |
| `toDate(ts) = ...` | ❌ | 对排序列套函数导致无法使用下标；应改写成范围 `ts >= ... AND ts < ...` |

> **重要设计洞察（本仓库）**：`events_local` 的排序键以 `event_type` 开头，非常适合「按事件类型 + 时间区间」的查询（如 `purchase` 漏斗）；而「跨全部 event_type 的最近 15 分钟看板」无法用主索引，只能靠 `PARTITION BY toYYYYMM(ts)` 把范围缩到当月分区，再扫描该月事件数据。第 7 章会通过**物化视图预聚合**解决这类看板查询，而不是去改明细表排序键。

### 3.2 类型、基数与存储成本

| 建模决策 | 推荐 | 避免 | 原因 |
| --- | --- | --- | --- |
| 低基数维度 | `LowCardinality(String)`（本仓库 `event_type`、`source`） | 普通 `String` | 字典化存储 + 向量化比较更快；字典字典本身常驻内存 |
| 高基数标识 | `String` / `FixedString` / `UUID` | `LowCardinality(String)` | 字典膨胀到接近行数时收益为负，且内存占用不可控 |
| 可空列 | 用默认值（`''`、`0`、`toDateTime64(0)`）或单独标志列 | 大量 `Nullable(T)` | Nullable 增加 null 映射列与过滤分支，影响压缩与性能 |
| 金额 | `Decimal(18,2)` 或整数「分」 | `Float64` | 浮点聚合会出现精度误差，GMV 对账不可接受 |
| 枚举 | 会稳定枚举用 `Enum8`；会演进用 `LowCardinality(String)` | 频繁 `ALTER Enum` | 增加枚举值需 DDL；值会变时字符串更灵活 |
| ID 哈希 | `UInt64`/`FixedString(16)` | 长十六进制 `String` 存高基数 ID | 可读性 vs 空间/比较速度权衡；本仓库保留 `String` 以兼容上游 |
| 时间 | `DateTime64(3, 'UTC')`（本仓库） | 本地时区 `DateTime` / 字符串 | 统一 UTC 避免夏令时与跨区统计错误；毫秒精度匹配上游 `ts` |
| 压缩 | 默认 LZ4；冷列/大文本可显式 `CODEC(ZSTD(3))` | 全表盲目 ZSTD | ZSTD 节省空间但 CPU 更高，实时查询热列保持 LZ4 |
| 排序键列宽 | 尽量窄（整数、低基数枚举、时间） | 用 `String` 路径或 `payload` 原文 | 排序键会进入主索引并在每 granule 比较，越窄越快 |

### 3.3 时间语义：`DateTime64(3, 'UTC')` 与 `ts` / `ingested_at` 双时间

本仓库表中有两个时间：

- `ts DateTime64(3, 'UTC')`：**事件发生时间**（上游提供的 epoch 秒/毫秒/ISO-8601，经 [`transforms.py`](../../../pipelines/streaming/transforms.py) 归一化为 UTC）。分区、TTL、排序都基于 `ts`，代表「业务时间」。
- `ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)`：**摄入时间**（ClickHouse 写入时刻），既是 Replacing 的版本列，也用于计算新鲜度延迟 `now64(3) - max(ingested_at)`。

设计要点：

- 业务时间决定 TTL 与分区——迟到数据若 `ts` 超 90 天会在下次合并被清理；上游时间戳异常（未来时间/1970）应在上游即被校验拒绝。
- 版本列用 `ingested_at` 而不是 `ts`：同一条事件重复投递时 `ts` 相同，`ingested_at` 必然更新，能保证「最新一次写入获胜」。
- 时区：`toYYYYMM(ts)` 基于 UTC 月份；若业务需要按本地自然月分区，需明确使用 `toYYYYMM(toTimeZone(ts, 'Asia/Shanghai'))` 并接受分区边界偏移。

### 3.4 分区策略：分区是「管理单位」，不是「查询加速万能药」

| 分区粒度 | 适用数据量（单副本压缩后） | 说明 |
| --- | --- | --- |
| `toYYYYMM(ts)`（按月，本仓库） | 数十 GB/月 到 数 TB/月 | 分区数适中，TTL 整月删除高效，查询常按自然月/近 N 天 |
| `toMonday(ts)` / `toYYYYMMDD(ts)`（按周/天） | 日增数百 GB 以上 | 分区多 → part 多、Keeper 元数据多、跨分区查询开销大；天分区用于「按天回灌/重算」 |
| `toStartOfHour(ts)` | 仅在极端单表（每小时数十 GB）且按小时删除时考虑 | 一般不建议：分区爆炸 |
| `cityHash64(user_id) % 16` 等高基数 | ❌ | 百万级分区 → 元数据爆炸、合并崩溃 |
| 不分区（空 `PARTITION BY`） | 小表/维表/高吞吐追加且不按时间删 | 所有 part 在同一分区，完全依赖排序键 |

**经验法则**：

1. 分区数控制在**几百到几千**量级（`system.parts` 中活跃分区数）；避免「行级/用户级」高基数分区键。
2. 分区键表达式应能覆盖最常见的「删除/归档」边界（本仓库 90 天 TTL 按月分区）。
3. 优先保证**排序键包含时间**以支持时间范围过滤；分区键是粗粒度裁剪的补充。
4. 注意 `ReplacingMergeTree` 的去重边界 = 分区（见 3.8 与 6.6）。

### 3.5 排序键设计：围绕访问模式反推

设计步骤：列出 Top 5 查询 → 提取等值过滤列、范围过滤列、分组列 → 把「等值在前、范围在后、高基数去重键最后」作为默认排序。

**模式 A：事件明细（本仓库 `events_local`）**

```sql
PARTITION BY toYYYYMM(ts)
ORDER BY (event_type, ts, event_id)
```

- 等值：`event_type`；范围：`ts`；唯一化：`event_id` 放最后，保证每个 `event_type + ts` 分组内的存储有序，且同一事件天然同键。
- 代价：跨 `event_type` 的时间范围扫描无法利用主索引（见 3.1），由 MV 汇总解决。
- 若重新设计，可评估 `ORDER BY (toStartOfInterval(ts, INTERVAL 5 MINUTE), event_type, event_id)` 之类的时间优先排序，以服务跨类型时间窗看板；但会削弱按 `event_type` 单列过滤的定位精度，**必须**用真实查询做基准再决定。

**模式 B：订单明细 / 订单状态（`training.orders_local` 示例，第 7 章使用）**

上游订单事件 payload：

```json
{"order_id":"o-1001","user_id":"u-42","amount":128.50,"currency":"CNY","country":"CN","status":"paid","sku":"sku-9"}
```

推荐建模（每个订单当前状态由 `ReplacingMergeTree(updated_at)` 的排序键 `order_id` 唯一）：

```sql
CREATE TABLE IF NOT EXISTS training.orders_local ON CLUSTER lakehouse
(
    order_id    String,
    user_id     String,
    amount      Decimal(18, 2),
    currency    LowCardinality(String),
    country     LowCardinality(String),
    status      LowCardinality(String),
    sku         LowCardinality(String),
    updated_at  DateTime64(3, 'UTC'),
    event_id    String,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(updated_at)
ORDER BY (order_id, updated_at);      -- 同订单多版本相邻，FINAL 时按版本保留最新
```

访问模式对照：

| 查询 | 排序键利用情况 | 建议 |
| --- | --- | --- |
| 单订单详情 `WHERE order_id = ?` | ✅ 全键/前缀精确定位 | 无需额外索引 |
| 某国家某天 GMV | ❌ 需扫 `country`+`updated_at` | 建 `orders_by_country_daily` MV（AggregatingMergeTree） |
| 用户订单列表 `WHERE user_id = ? ORDER BY updated_at DESC` | ❌ | 建 `ORDER BY (user_id, updated_at, order_id)` 二级表或 MV 同步写入 |
| 状态变更漏斗 | ❌ | 建事件级状态表或 MV `windowFunnel` |

> 结论：**一个明细表只服务一类主访问路径**。不同访问路径用物化视图或「双写/派生表」满足；不要试图用 8 列排序键讨好所有查询。

### 3.6 JSON 字段：String 还是 JSON 类型？

本仓库上游 `payload` 是**任意 JSON**，管道将其序列化为紧凑字符串（`json.dumps(..., separators=(',', ':'), ensure_ascii=False, sort_keys=True)`），ClickHouse 中存为 `String`（见 [`transforms.py`](../../../pipelines/streaming/transforms.py) 与 [`ingest.py`](../../../pipelines/streaming/ingest.py)）。这样做的优点：schema 无关、写入零解析、压缩友好（同模式 JSON 压缩率高）；缺点：查询需要显式解析函数。

```sql
-- 在 String 上按路径提取（只解析必要的字段；JSONExtract* 系列会缓存解析结果）
SELECT
    JSONExtractString(payload, 'country')            AS country,
    JSONExtractFloat(payload, 'amount')              AS amount,
    JSONExtractString(payload, 'url')                AS url,
    toFloat64OrZero(JSONExtractRaw(payload, 'amount')) AS amount_safe
FROM lakehouse.events FINAL
WHERE event_type = 'page_view'
  AND ts >= now() - INTERVAL 1 HOUR
LIMIT 5;

-- 直接按 JSON 字段过滤（注意：通常无法跳过 granule，需配合 event_type/ts 前缀）
SELECT count()
FROM lakehouse.events FINAL
WHERE event_type = 'purchase'
  AND JSONExtractString(payload, 'country') = 'CN'
  AND ts >= now() - INTERVAL 1 DAY;
```

**何时升级为 `JSON` 类型或结构化列**：

- 若某几个字段被高频过滤/分组（如 `country`、`amount`、`status`），最佳做法是**提升为独立列**（`LowCardinality(String)`/`Decimal`），在写入时物化（`MATERIALIZED` 列或流处理提取），再配排序键/跳数索引。
- ClickHouse 25.3 起 `JSON` 类型在 OSS 生产可用，支持子列、`max_dynamic_paths`、类型 hint、`SKIP` 等；26.3 可评估，但需注意磁盘布局与老版本兼容性。详见 [JSON Data Type](https://clickhouse.com/docs/sql-reference/data-types/newjson)。

### 3.7 物化视图（Materialized View）：ClickHouse 的「实时触发器」

先纠正一个常见误解：ClickHouse 的物化视图**不是**定时刷新的结果缓存，而是**写入触发器**——源表每收到一个 INSERT 数据块，MV 就把该块的 `SELECT` 结果写入目标表；历史数据不会自动回填（除非 `POPULATE` 或 `INSERT SELECT` 手工回填；`POPULATE` 有丢写窗口，不推荐）。

```mermaid
flowchart LR
    SRC["源表<br/>events / events_local<br/>（MergeTree / Replacing）"] -->|"每次 INSERT 的 block"| MVQ["MV 的 SELECT 转换<br/>过滤 + 抽取 + 预聚合"]
    MVQ -->|"写入 -State 状态"| TGT["目标表<br/>AggregatingMergeTree<br/>(event_type, minute, country)"]
    TGT -->|"查询：-Merge 合并状态"| DASH["看板查询"]
    SRC -->|"直接查询（FINAL 去重）"| ADHOC["临时探索"]
    HIST["历史数据回填<br/>INSERT INTO target SELECT ... GROUP BY ..."] -.-> TGT
```

**ER 关系视图（本仓库事件域 + 第 7 章订单域）**：

```mermaid
erDiagram
    EVENTS_DIST ||--o{ EVENTS_LOCAL : "Distributed 分发到各 shard"
    EVENTS_LOCAL ||--o{ MV_EVENT_MINUTE : "INSERT 触发"
    MV_EVENT_MINUTE }o--|| AGG_EVENTS_MINUTE : "写入 -State"
    ORDERS_SRC ||--o{ ORDERS_LOCAL : "写入"
    ORDERS_LOCAL ||--o{ MV_ORDER_GMV_1M : "INSERT 触发"
    MV_ORDER_GMV_1M }o--|| AGG_ORDER_GMV_1M : "写入 -State"

    EVENTS_LOCAL {
        String event_id "排序键第3位"
        LowCardinality event_type "排序键第1位"
        DateTime64 ts "UTC 毫秒，排序键第2位"
        LowCardinality source
        String payload "紧凑 JSON 原文"
        DateTime64 ingested_at "版本列 + 新鲜度"
    }
    AGG_ORDER_GMV_1M {
        DateTime minute "排序键"
        LowCardinality country "排序键"
        AggregateFunction sumState_gmv "sumState(Decimal)"
        AggregateFunction uniqState_orders "uniqState(order_id)"
        SimpleAggregateFunction max_ingested_at
    }
```

**标准写法（TO 目标表，推荐，便于多个 MV 复用与独立演进）**：

```sql
-- 1) 目标表：AggregatingMergeTree，列存 AggregateFunction 状态
CREATE TABLE IF NOT EXISTS training.order_gmv_1m_agg ON CLUSTER lakehouse
(
    minute      DateTime,
    country     LowCardinality(String),
    gmv_state   AggregateFunction(sum, Decimal(18, 2)),
    orders_state AggregateFunction(uniq, String),
    max_ingested_at SimpleAggregateFunction(max, DateTime64(3, 'UTC'))
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (minute, country);

-- 2) 物化视图：只在插入时计算
CREATE MATERIALIZED VIEW IF NOT EXISTS training.order_gmv_1m_mv ON CLUSTER lakehouse
TO training.order_gmv_1m_agg
AS
SELECT
    toStartOfMinute(updated_at)            AS minute,
    country,
    sumState(amount)                       AS gmv_state,
    uniqState(order_id)                    AS orders_state,
    max(ingested_at)                       AS max_ingested_at
FROM training.orders_local
WHERE status = 'paid'
GROUP BY minute, country;

-- 3) 查询：用 -Merge 聚合状态
SELECT
    minute,
    country,
    sumMerge(gmv_state)   AS gmv,
    uniqMerge(orders_state) AS orders
FROM training.order_gmv_1m_agg
WHERE minute >= now() - INTERVAL 1 HOUR
GROUP BY minute, country
ORDER BY minute DESC, gmv DESC;
```

**生产注意**：

- **源表是 Replacing 时，MV 看到的是「未去重的原始插入」**：重复投递会重复累加到 `sumState`。解决：(a) 用 `uniqState(order_id)` 去重计数并可配合 `argMaxState` 取每订单最新状态后求和；(b) 在写入层做幂等（例如 Distributed 表的 `insert_deduplicate`、上游按 `event_id` 去重）；(c) 看板对账接受分钟级近似，日终用批处理校准。第 7 章给出可落地的组合方案。
- **回填**：`INSERT INTO training.order_gmv_1m_agg SELECT ... FROM training.orders_local ... GROUP BY ...`；注意 `-State` 列需用对应 `-State` 函数生成，MV 自动处理后续增量。
- **POPULATE 慎用**：创建期间源表的新写入不会被捕获；推荐「先建表 → 回填 → 再建 MV」顺序。
- **MV 链路阻塞写入**：源表 INSERT 会同步等待 MV 目标表写入完成（分布式表下由各 shard 本地 MV 执行）；复杂 MV（重 JOIN/大状态）会直接拖慢写入与复制队列。

### 3.8 去重：FINAL、argMax 与 `do_not_merge_across_partitions_select_final`

本仓库在 at-least-once 投递下依赖 `ReplicatedReplacingMergeTree(ingested_at)` 在 merge 时最终去重；但「查询必须精确」时有三板斧：

**① `FINAL`：查询时归并去重**

```sql
-- 精确去重（代价：需按排序键归并同一分区的所有活跃 part）
SELECT count() FROM lakehouse.events FINAL WHERE ts >= now() - INTERVAL 1 HOUR;

-- 分区内独立 FINAL：各分区并行处理，避免跨分区归并
-- 前提：同一排序键的所有版本必定落在同一分区（本表 ts 决定 toYYYYMM(ts)，天然满足）
SELECT count()
FROM lakehouse.events FINAL
WHERE ts >= now() - INTERVAL 1 HOUR
SETTINGS do_not_merge_across_partitions_select_final = 1;
```

- 在 MergeTree 表上直接查询时可行；在 `Distributed` 表（`events`）上加 `FINAL`，会把 `FINAL` 下推到每个 shard 的本地表执行。
- `FINAL` 的代价 ≈ 读取并归并该分区全部活跃 part 的排序键（及被选列）。part 越多、重复越多，代价越高；配合 `OPTIMIZE` 让分区内 part 变少会显著降低 `FINAL` 成本。
- `do_not_merge_across_partitions_select_final=1` 只有在「分区键保证同一逻辑行不会跨分区」时才安全；本表排序键含 `ts` 且分区只由 `ts` 派生，安全。若排序键不含分区列（例如按 `user_id` 分区但排序键只有 `event_id`），则同一键可能跨分区存在多版本，此时关闭该设置或避免使用。

**② `argMax`：在聚合层取每个键的最新值**

```sql
-- 不依赖 FINAL：按业务键取 ingested_at 最大的那条记录
SELECT
    event_id,
    argMax(event_type, ingested_at) AS event_type,
    argMax(ts, ingested_at)         AS ts,
    argMax(payload, ingested_at)    AS payload,
    max(ingested_at)                AS last_ingested_at
FROM lakehouse.events
WHERE ts >= now() - INTERVAL 1 HOUR
GROUP BY event_id;
```

`argMax` 在分布式表上也能先做「本地部分聚合」再二次合并，通常比把明细 `FINAL` 拉到协调节点更省网络；适合按 `event_id` 取最新、按 `order_id` 取最新状态。

**③ 写入端去重（Replicated 表的 block 级幂等）**

Replicated 表对相同 block 的重复 INSERT 有基于 Keeper 的去重窗口（`replicated_deduplication_window`，默认记录 100 个 block id），配合确定性 block 内容可避免 Exactly-once 重试导致的重复 part。详见 5.6 与 10.3。

### 3.9 建模反模式清单

| 反模式 | 后果 | 正确做法 |
| --- | --- | --- |
| 每个用户/事件 ID 做分区键 | 分区数爆炸、Keeper 元数据与 part 数暴涨、merge 崩溃 | 用时间分区；高基数键放排序键/跳数索引 |
| 按天分区 + 每分钟批量写 | 每天一个分区持续生成大量小 part；跨月查询扫描过多分区 | 按月分区（本仓库）；或增大批量、启用异步插入/合并 |
| 排序键 `event_id` 放第一位 | 所有按时间/类型的查询全表扫 | 等值维度 + 时间在前 |
| 对所有列 `Nullable` | 过滤/聚合变慢、压缩变差 | 默认值 + 显式标志 |
| 金额用 `Float64` | 对账误差 | `Decimal` 或整数分 |
| 依赖 `ReplacingMergeTree` 不加 `FINAL` 就认为「没有重复」 | 看板偶发重复计数 | 查询加 `FINAL`/`argMax`，或 MV 用 `uniq`/`argMax` 去重 |
| 在 `String` JSON 上做复杂 `JSONExtract` 过滤大表 | 全扫解析，CPU 高 | 提升为独立列或建 MV |
| 高频 `UPDATE`/`DELETE` 单行 | mutation 堆积、重写 part | `ReplacingMergeTree` 插新版本；批量删除用 `DROP PARTITION`/轻量 DELETE |
| 用许多小表 / 小 MV | 元数据与合并开销大 | 合并宽表或按需保留少量 MV（一般 ≤ 10–20 个） |
| 在 MV 里做 JOIN 大表 | 每次写入触发 JOIN，复制/写入延迟飙升 | MV 只做轻量投影与预聚合；JOIN 放查询期或字典 |

### Lab 3：建模实战——订单表、JSON 查询、排序键前缀

```bash
# 1) 建 orders_local（训练用非复制 MergeTree；生产应改为 ReplicatedReplacingMergeTree）
ch --multiquery --query "
CREATE TABLE IF NOT EXISTS training.orders_local ON CLUSTER lakehouse
(
  order_id String,
  user_id String,
  amount Decimal(18,2),
  currency LowCardinality(String),
  country LowCardinality(String),
  status LowCardinality(String),
  sku LowCardinality(String),
  updated_at DateTime64(3,'UTC'),
  ingested_at DateTime64(3,'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(updated_at)
ORDER BY (order_id, updated_at);"

# 2) 插入同一订单的两个版本（模拟更新：status created -> paid，金额变化）
ch --query "INSERT INTO training.orders_local (order_id,user_id,amount,currency,country,status,sku,updated_at) VALUES
 ('o-1001','u-42',128.50,'CNY','CN','created','sku-9', now64(3) - INTERVAL 10 MINUTE),
 ('o-1001','u-42',128.50,'CNY','CN','paid','sku-9', now64(3) - INTERVAL 5 MINUTE),
 ('o-1002','u-7',59.90,'USD','US','paid','sku-2', now64(3) - INTERVAL 3 MINUTE)"

# 3) 不带 FINAL vs 带 FINAL
ch --query "SELECT order_id, status, amount FROM training.orders_local ORDER BY order_id, updated_at"
ch --query "SELECT order_id, status, amount FROM training.orders_local FINAL ORDER BY order_id"

# 4) 用 argMax 得到等价结果（不依赖 FINAL）
ch --query "SELECT order_id, argMax(status, ingested_at) AS status, argMax(amount, ingested_at) AS amount
            FROM training.orders_local GROUP BY order_id ORDER BY order_id"

# 5) 对 lakehouse.events 的 payload 做 JSON 提取
ch --query "SELECT event_type, JSONExtractString(payload,'url') AS url, count()
            FROM lakehouse.events FINAL
            WHERE ts >= now() - INTERVAL 1 DAY
            GROUP BY event_type, url ORDER BY count() DESC LIMIT 5"
```

**预期观察**：不带 `FINAL` 时 `o-1001` 可能返回两行（取决于是否已被后台合并）；带 `FINAL` 与 `argMax` 都只返回 `paid` 一行。执行 `OPTIMIZE TABLE training.orders_local FINAL` 后再查不带 `FINAL` 也只剩一行——但要记住这是「碰巧合并了」，生产查询不能依赖它。

### 本篇官方参考

- 建表与排序键：[CREATE TABLE](https://clickhouse.com/docs/sql-reference/statements/create/table)、[Sparse primary indexes](https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes)
- 自定义分区键：[Custom Partitioning Key](https://clickhouse.com/docs/engines/table-engines/mergetree-family/custom-partitioning-key)
- ReplacingMergeTree 深度指南：[Working with ReplacingMergeTree](https://clickhouse.com/docs/guides/replacing-merge-tree)
- 物化视图：[CREATE VIEW](https://clickhouse.com/docs/sql-reference/statements/create/view)、[AggregatingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree)
- 低基数类型与 JSON：[LowCardinality](https://clickhouse.com/docs/sql-reference/data-types/lowcardinality)、[JSON Data Type](https://clickhouse.com/docs/sql-reference/data-types/newjson)
- 相关设置：[Session Settings](https://clickhouse.com/docs/operations/settings/settings)

### 本章自测

<details>
<summary>1. `ORDER BY (event_type, ts, event_id)` 下，`WHERE ts > now() - INTERVAL 10 MINUTE` 能用主索引吗？怎么优化？</summary>

不能（缺少最左列 `event_type`），只能靠 `PARTITION BY toYYYYMM(ts)` 裁剪到当月分区后扫描。优化方式：加 `event_type` 过滤；或为跨类型时间窗看板建立按时间聚合的 MV/投影。
</details>

<details>
<summary>2. 为什么本仓库用 `ingested_at` 作为 `ReplacingMergeTree` 的版本列而不是 `ts`？</summary>

同一事件重复投递时业务时间 `ts` 相同，无法区分新旧；`ingested_at` 在每次写入时更新（`now64(3)`），保证 merge 保留最后摄入的版本。同时它还用于监控新鲜度延迟。
</details>

<details>
<summary>3. 物化视图在源表 UPDATE 时会更新吗？源表是 ReplacingMergeTree 时 MV 有什么坑？</summary>

不会：MV 只在 INSERT 时触发，源表 merge 去重或 mutation 不会重算 MV。若源表是 Replacing，重复插入会重复进入 MV，预聚合结果可能重复计数；需要用 `uniq`/`argMax` 状态、写入端幂等，或接受近似并离线校准。
</details>

<details>
<summary>4. `do_not_merge_across_partitions_select_final=1` 的前提是什么？本仓库的表满足吗？</summary>

前提是同一逻辑键的所有版本都落在同一分区。本表 `ts` 同时决定分区（`toYYYYMM(ts)`）并包含在排序键中，相同排序键必然同月同分区，因此满足。
</details>

<details>
<summary>5. 为什么说不应把 `country` 这类字段留在 `payload` JSON 字符串里做高频看板分组？</summary>

每次查询都要扫描并解析 `payload`，无法利用排序键/分区；应提升为 `LowCardinality(String)` 独立列（写入时提取），并配合聚合 MV 或排序键。
</details>

---

## 第 4 章 GKE 部署架构精讲：Keeper + ReplicatedMergeTree on Kubernetes

> 本章逐文件拆解本仓库的 Helm Chart（[`charts/clickhouse/`](../../../charts/clickhouse)），并串起从 Dataflow worker 到 ClickHouse HTTP 8123 的完整请求路径。读完后你应能独立回答：「扩一个 shard 要改什么？」「为什么 Pod 用 Parallel 启动？」「Keeper 挂了会怎样？」。

### 4.1 生产形态全景（对应 `values-prod.yaml`）

```mermaid
flowchart TB
    subgraph GCP["GCP 项目 / VPC（10.0.0.0/8）"]
        DFW["Dataflow worker Pod<br/>（同 VPC，访问 8123）"]
        BIW["BI / 堡垒机"]
        subgraph GKE["GKE 私有集群 lakehouse（Dataplane V2 + Workload Identity + 托管 Prometheus）"]
            subgraph CHPOOL["节点池 clickhouse（非 Spot，taint workload=clickhouse:NoSchedule，SURGE 1/0）"]
                subgraph NS["namespace lakehouse"]
                    ILB["Service clickhouse<br/>type=LoadBalancer, internal<br/>8123 / 9000<br/>loadBalancerSourceRanges: 10.0.0.0/8"]
                    SS["StatefulSet clickhouse-server（replicas=4, Parallel）"]
                    P0["Pod server-0<br/>shard=0 replica=0<br/>PVC 500Gi premium-rwo"]
                    P1["Pod server-1<br/>shard=0 replica=1<br/>PVC 500Gi"]
                    P2["Pod server-2<br/>shard=1 replica=0<br/>PVC 500Gi"]
                    P3["Pod server-3<br/>shard=1 replica=1<br/>PVC 500Gi"]
                    KS["StatefulSet clickhouse-keeper（replicas=3, Parallel）"]
                    K0["keeper-0 server_id=1<br/>PVC 20Gi"]
                    K1["keeper-1 server_id=2<br/>PVC 20Gi"]
                    K2["keeper-2 server_id=3<br/>PVC 20Gi"]
                    CM["ConfigMap server-config<br/>config.xml / users-lakehouse.xml / users-default.xml"]
                    KC["ConfigMap keeper-config<br/>每 Pod 一份 XML"]
                    NP["NetworkPolicy server + keeper"]
                    PDB["PDB minAvailable: 2"]
                    PM["PodMonitoring :9363/metrics 30s"]
                    SA["KSA clickhouse → GSA lakehouse-clickhouse（Workload Identity）"]
                end
            end
        end
    end
    DFW -->|"HTTP 8123（写）"| ILB
    BIW -->|"HTTP/native reader 只读"| ILB
    ILB --> P0 & P1 & P2 & P3
    SS --> P0 & P1 & P2 & P3
    KS --> K0 & K1 & K2
    P0 & P1 & P2 & P3 -.->|"Keeper 9181 会话 / 元数据与复制日志"| K0 & K1 & K2
    K0 <-->|"Raft 9234"| K1 <-->|"Raft 9234"| K2
    P0 <-->|"9009 复制"| P1
    P2 <-->|"9009 复制"| P3
    P0 -.->|"9000 Distributed 查询"| P2
    CM -.-> SS
    KC -.-> KS
    PM -.->|"抓取"| P0
    PDB -.-> SS
    SA -.-> P0
```

### 4.2 Pod 序号 → shard/replica 映射

StatefulSet 的 Pod 名称固定为 `<name>-<ordinal>`，Chart 用 `shards × replicas` 作为总副本数，并在容器启动脚本里把序号换算为 ClickHouse 的 `macros`（[`server.yaml`](../../../charts/clickhouse/templates/server.yaml)）：

```yaml
command:
  - bash
  - -c
  - |
    set -euo pipefail
    ORDINAL="${HOSTNAME##*-}"
    export CH_SHARD="$((ORDINAL / ${CH_REPLICAS:-1}))"
    export CH_REPLICA="$((ORDINAL % ${CH_REPLICAS:-1}))"
    exec /entrypoint.sh clickhouse-server
```

| 环境 | `shards` | `replicas` | Pod | `ORDINAL` | `CH_SHARD` | `CH_REPLICA` | Keeper 复制路径 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| dev | 1 | 1 | `clickhouse-server-0` | 0 | 0 | 0 | `/clickhouse/tables/0/lakehouse/events_local` |
| prod | 2 | 2 | `clickhouse-server-0` | 0 | 0 | 0 | `/clickhouse/tables/0/...` |
| prod | 2 | 2 | `clickhouse-server-1` | 1 | 0 | 1 | 同 shard 0，副本 `1` |
| prod | 2 | 2 | `clickhouse-server-2` | 2 | 1 | 0 | `/clickhouse/tables/1/...` |
| prod | 2 | 2 | `clickhouse-server-3` | 3 | 1 | 1 | 同 shard 1，副本 `1` |

要点：

- 映射规则：`shard = ordinal / replicas`（整除），`replica = ordinal % replicas`。同一 shard 的 Pod 在 StatefulSet 中**连续编号**，扩容 `replicas`（2→3）会导致所有已有 Pod 的 shard 归属变化（`ordinal=1` 从 shard0/replica1 变成 shard0/replica2，`ordinal=2` 从 shard1/replica0 变成 shard0/replica... 等等）——**这是生产变更的雷区**：请先扩 shard 或按整组扩 replicas 并评估 `macros` 变化对复制路径的影响，必要时新建表重灌。运维文档（[`operations.md`](../../operations.md) §6）提到的扩容路径要结合本表谨慎执行。
- Keeper 路径中的 `{shard}`、`{replica}` 由 ClickHouse 用 `config.xml` 中的 `<macros>` 替换；Chart 通过 `from_env` 把容器环境变量 `CH_SHARD`/`CH_REPLICA` 注入宏：

```xml
<macros>
  <shard from_env="CH_SHARD"/>
  <replica from_env="CH_REPLICA"/>
  <cluster>lakehouse</cluster>
</macros>
```

- `exec /entrypoint.sh clickhouse-server`：保留官方镜像 entrypoint 的初始化行为（目录准备、`config.d`/`users.d` 预处理、启动 server），脚本用 `exec` 让 ClickHouse 成为 1 号进程以正确接收 `SIGTERM` 并优雅停机（`terminationGracePeriodSeconds: 180`）。
- `CH_REPLICAS` 由 Helm 在 env 中注入 `"{{ .Values.server.replicas }}"`，修改 `replicas` 值会触发 Pod 模板变化 → StatefulSet 滚动重建。

### 4.3 Keeper 集群：Raft 协调与配置

Keeper 配置在 [`configmap-keeper.yaml`](../../../charts/clickhouse/templates/configmap-keeper.yaml) 中**按 Pod 名生成独立 XML**（`clickhouse-keeper-0`、`-1`、`-2`），通过 `subPathExpr: $(POD_NAME)` 挂载到 `/etc/clickhouse-keeper/keeper_config.xml`，确保每个 Pod 有唯一 `server_id`，而 Raft 成员列表包含所有节点。

```xml
<keeper_server>
  <tcp_port>9181</tcp_port>
  <server_id>1</server_id>                    <!-- 由 index+1 生成，与 Pod 序号一一对应 -->
  <log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
  <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
  <coordination_settings>
    <operation_timeout_ms>10000</operation_timeout_ms>
    <session_timeout_ms>30000</session_timeout_ms>
    <raft_logs_level>warning</raft_logs_level>
  </coordination_settings>
  <raft_configuration>
    <server><id>1</id><hostname>clickhouse-keeper-0.clickhouse-keeper-headless.lakehouse.svc.cluster.local</hostname><port>9234</port></server>
    <server><id>2</id><hostname>clickhouse-keeper-1.clickhouse-keeper-headless.lakehouse.svc.cluster.local</hostname><port>9234</port></server>
    <server><id>3</id><hostname>clickhouse-keeper-2.clickhouse-keeper-headless.lakehouse.svc.cluster.local</hostname><port>9234</port></server>
  </raft_configuration>
</keeper_server>
```

```mermaid
sequenceDiagram
    autonumber
    participant S as clickhouse-server-0
    participant L as Keeper Leader（如 keeper-0）
    participant F as Keeper Followers（keeper-1/2）
    participant R as 同 shard 的另一副本 server-1
    S->>L: 建立会话（session_timeout_ms=30s），注册副本 /replicas/0
    S->>L: INSERT 成功后写复制日志条目（GET_PART 等）
    L->>F: Raft 复制日志条目到多数派（3 节点需 2 个确认）
    F-->>L: ACK（多数派达成，条目提交）
    R->>L: 轮询/监听自己的复制队列
    R->>R: 从 server-0 的 9009 端口拉取 part（HTTP interserver）
    R->>L: 更新 /replicas/1 元数据与 log_pointer
    Note over L,F: Leader 故障：剩余多数派（≥2）选出新 Leader，会话保持或重建
    Note over S,L: 失去多数派（<2）：写入被拒绝/副本转只读（is_readonly=1）
```

- **法定人数**：N 个 Keeper 的多数派为 `⌊N/2⌋+1`。生产 3 副本容忍 1 节点故障；开发 1 副本**没有容错**，Keeper 重启期间 server 会进入只读或无法写入。
- **`podManagementPolicy: Parallel`**：3 个 Keeper Pod 同时创建，Raft 才能同时选主；若按默认 OrderedReady，第一个 Pod 等不到多数派永远 NotReady，形成死锁。
- **Keeper 无状态依赖很少**：状态在 PVC 的 `coordination/log` 与 `snapshots`；`automountServiceAccountToken: false` 降低攻击面；探针为 TCP 9181（`initialDelaySeconds: 10` / liveness 30s、`failureThreshold: 6`，`terminationGracePeriodSeconds: 60`）。
- **NetworkPolicy**：Keeper 只允许同 Chart 实例（`app.kubernetes.io/name=clickhouse` 且 `instance=clickhouse`）的 Pod 访问 9181/9234，杜绝其他工作负载直连。

### 4.4 Server 配置合并：`config.xml` + `conf.d`

官方镜像自带 `/etc/clickhouse-server/config.xml`。Chart 将 ConfigMap 中的 `config.xml` 挂载为 `/etc/clickhouse-server/config.d/lakehouse.xml`，ClickHouse 启动时按文件名递归合并 `config.d/*.xml`（[官方：Configuration Files](https://clickhouse.com/docs/operations/configuration-files)），因此只需写「差异部分」：

```xml
<!-- 来自 templates/configmap-server.yaml，挂载为 config.d/lakehouse.xml -->
<clickhouse>
  <listen_host>0.0.0.0</listen_host>                         <!-- 容器内监听所有网卡，否则 K8s Service 无法访问 -->
  <max_server_memory_usage_to_ram_ratio>0.8</max_server_memory_usage_to_ram_ratio>
  <prometheus>                                              <!-- 9363 /metrics，对应 PodMonitoring -->
    <port>9363</port>
    <endpoint>/metrics</endpoint>
    <metrics>true</metrics>
    <asynchronous_metrics>true</asynchronous_metrics>
    <events>true</events>
    <errors>true</errors>
    <histograms>true</histograms>
  </prometheus>
  <remote_servers>
    <lakehouse>                                             <!-- clusterName，与 ON CLUSTER lakehouse 对应 -->
      <shard>
        <internal_replication>true</internal_replication>  <!-- Distributed 每 shard 只写一个副本，复制交给表引擎 -->
        <replica><host>clickhouse-server-0.clickhouse-server-headless.lakehouse.svc.cluster.local</host><port>9000</port></replica>
        <replica><host>clickhouse-server-1.clickhouse-server-headless.lakehouse.svc.cluster.local</host><port>9000</port></replica>
      </shard>
      <shard> ... </shard>
    </lakehouse>
  </remote_servers>
  <zookeeper>                                               <!-- Keeper 节点，端口 9181 -->
    <node><host>clickhouse-keeper-0.clickhouse-keeper-headless.lakehouse.svc.cluster.local</host><port>9181</port></node>
    <node><host>clickhouse-keeper-1.clickhouse-keeper-headless.lakehouse.svc.cluster.local</host><port>9181</port></node>
    <node><host>clickhouse-keeper-2.clickhouse-keeper-headless.lakehouse.svc.cluster.local</host><port>9181</port></node>
  </zookeeper>
  <macros><shard from_env="CH_SHARD"/><replica from_env="CH_REPLICA"/><cluster>lakehouse</cluster></macros>
  <distributed_ddl><path>/clickhouse/task_queue/ddl</path></distributed_ddl>
</clickhouse>
```

| 配置项 | 作用 | 与教学/生产的关联 |
| --- | --- | --- |
| `<listen_host>0.0.0.0</listen_host>` | 监听容器网卡 | 官方默认配置只监听 localhost/::1，K8s 下必须放开 |
| `remote_servers.lakehouse` | 定义集群 shard×replica 拓扑 | `lakehouse.events`（Distributed）与 `ON CLUSTER lakehouse` 的 `cluster` 参数都指向它；主机名用无头 Service 的 FQDN，Pod 重建后 DNS 不变 |
| `internal_replication=true` | Distributed 写入每个 shard 只落一个副本，再靠 Replicated 表引擎复制 | 避免每副本重复写导致复制冲突与放大 |
| `zookeeper` | 指向 Keeper 客户端端口 9181 | 3 节点列表；Keeper 地址来自 `keeper.replicas` 循环渲染 |
| `macros` | `{shard}`/`{replica}` 占位符与 `{cluster}` | Keeper 路径与 `ON CLUSTER` 宏替换；由环境变量注入，无需为每个 Pod 生成 ConfigMap 片段 |
| `distributed_ddl.path` | 分布式 DDL 任务队列路径 | `make ddl` 的 `ON CLUSTER lakehouse` 依赖它；执行状态可查 `system.distributed_ddl_queue` |
| `prometheus` | 暴露 Prometheus 指标 | 9363 端口；`PodMonitoring` 抓取 `/metrics` |
| `max_server_memory_usage_to_ram_ratio=0.8` | server 进程内存上限 = 容器可见内存的 80% | 生产 limit 24Gi → 约 19.2Gi；留余量给页缓存与系统 |

> 排错时可在容器内查看合并后的配置：`kubectl -n lakehouse exec clickhouse-server-0 -- cat /var/lib/clickhouse/preprocessed_configs/config.xml`（路径以镜像实际为准，通常是 `/etc/clickhouse-server/preprocessed/config.xml` 或启动日志中的路径）。

### 4.5 用户配置：`users.d` 三文件与密码 `from_env`

[`configmap-server.yaml`](../../../charts/clickhouse/templates/configmap-server.yaml) 同时渲染三个用户文件，分别只读挂载到 `/etc/clickhouse-server/users.d/`：

```xml
<!-- users-lakehouse.xml -->
<clickhouse>
  <profiles>
    <readonly><readonly>1</readonly></readonly>
  </profiles>
  <users>
    <lakehouse>
      <password from_env="CH_WRITER_PASSWORD"/>
      <networks><ip>::/0</ip></networks>
      <profile>default</profile>
      <quota>default</quota>
      <access_management>0</access_management>
    </lakehouse>
    <reader>
      <password from_env="CH_READER_PASSWORD"/>
      <networks><ip>::/0</ip></networks>
      <profile>readonly</profile>
      <quota>default</quota>
      <access_management>0</access_management>
    </reader>
  </users>
</clickhouse>
```

```xml
<!-- users-default.xml：锁定镜像自带 default 用户，仅本机可用 -->
<clickhouse>
  <users>
    <default>
      <password replace="replace"></password>
      <networks replace="replace">
        <ip>127.0.0.1</ip>
        <ip>::1</ip>
      </networks>
    </default>
  </users>
</clickhouse>
```

- `from_env` 让密码只存在于进程环境变量，ConfigMap 与 Helm values 中**没有明文密码**。
- `replace="replace"` 很关键：镜像默认 `users.xml` 里 `default` 的 `networks` 包含 `::/0`，必须显式替换而不是追加，才能把它锁死在本机。
- `reader` 的 `readonly=1`：只允许读查询与设置会话级参数，不能写数据、不能 DDL。`lakehouse` 用 `default` profile 且 `access_management=0`（不可通过 SQL 管理用户/授权），权限完全声明式地由 GitOps 配置决定。
- 这套 XML 用户与 SQL RBAC 的对比、以及轮换流程见第 9 章。

### 4.6 Service 与网络：无头 Service、Internal LoadBalancer、NetworkPolicy

**① 无头 Service（headless）**：`clickhouse-server-headless`（8123/9000）与 `clickhouse-keeper-headless`（9181/9234），`clusterIP: None` 且 `publishNotReadyAddresses: true`。作用：

- 为每个 Pod 提供稳定 DNS：`clickhouse-server-<ordinal>.clickhouse-server-headless.lakehouse.svc.cluster.local`。`remote_servers` 与 Keeper raft 配置全部用这套 FQDN；Pod 重启换 IP 也不影响拓扑。
- `publishNotReadyAddresses: true` 让未就绪的 Pod 也有 DNS 记录，副本间复制与 Raft 启动时不会因「等对方 Ready 才解析」而互相卡死。

**② Internal LoadBalancer Service `clickhouse`**：

```yaml
metadata:
  annotations:
    networking.gke.io/load-balancer-type: Internal   # GKE 内网负载均衡器，仅 VPC 内可达
spec:
  type: LoadBalancer
  loadBalancerSourceRanges: ["10.0.0.0/8"]           # 生产 overlay 开启，限制客户端源网段
  ports:
    - {name: http, port: 8123, targetPort: 8123}
    - {name: native, port: 9000, targetPort: 9000}
```

- 为什么用 ILB 而不是 `ClusterIP`：Dataflow worker 运行在**同一 VPC 的独立 VM**（不在 GKE 集群内），无法访问 ClusterIP，需要 VPC 内可路由的内部 LB IP。Makefile 用 `kubectl get svc clickhouse -o jsonpath='{.status.loadBalancer.ingress[0].ip}'` 取该 IP 作为 `--clickhouse_host`。
- 只在集群内访问时可把 `server.service.type` 改为 `ClusterIP` 以省 ILB 费用（见 [`operations.md`](../../operations.md) §8）。
- **注意**：本仓库 ILB 链路是 VPC 内**明文 HTTP**；跨 VPC/混合云需补 TLS 或 PSC（第 9 章）。

**③ NetworkPolicy**：

```mermaid
flowchart LR
    subgraph ALLOWED["允许的入站"]
        A1["同 Chart 实例 Pod<br/>（server ↔ server, server → keeper）"]
        A2["VPC 内 10.0.0.0/8<br/>（Dataflow、BI、堡垒机）"]
    end
    subgraph SERVER["server Pod"]
        P8123["8123 HTTP"]
        P9000["9000 native"]
        P9009["9009 inter-server"]
        P9010["9010? 同实例规则包含"]
        P9363["9363 metrics"]
    end
    A1 --> P8123 & P9000 & P9009 & P9010
    A2 --> P8123 & P9000 & P9009
    P9363 -.->|"⚠️ 当前策略未显式放行 9363"| CHK["验证 PodMonitoring 抓取目标是否 UP"]
```

逐条解读 [`networkpolicy.yaml`](../../../charts/clickhouse/templates/networkpolicy.yaml)：

- `clickhouse-server` 策略只声明 `Ingress`：
  - 来源 1：同命名空间且 `app.kubernetes.io/name=clickhouse`、`instance=clickhouse` 的 Pod → 端口 8123、9000、9009、9010（复制与分布式查询）。
  - 来源 2：`ipBlock 10.0.0.0/8`（`networkPolicy.allowedCidr`）→ 端口 8123、9000、9009（VPC 客户端，含 Dataflow worker 的源 IP）。
- `clickhouse-keeper` 策略：仅允许同 Chart 实例 Pod 访问 9181、9234；不暴露给 `10.0.0.0/8`。
- **两个值得在实验中核实的点**：
  1. 策略未把 **9363** 列入任何入站规则；GMP 托管采集器抓取是否成功取决于其源 IP 与端口放行。若 `PodMonitoring` 目标显示 DOWN/无数据，需要在策略中为采集器放行 9363/tcp（对应 `server.metrics.port`）。
  2. 策略未限制 Egress；ClickHouse 访问 GCS（例如 `s3`/`gcs` 表函数回灌）依赖节点出网与 Workload Identity，GKE Dataplane V2 下如需强制出站控制可另加 Egress 策略。
- 另外，readiness/liveness 探针使用 `exec` 在容器内执行 `clickhouse-client`（走容器 loopback），不经过 Pod 网络入站策略，因此不会被 NetworkPolicy 误伤。

### 4.7 存储、资源与调度

| 项 | 配置 | 说明 |
| --- | --- | --- |
| PVC 模板 | `volumeClaimTemplates: data`，`ReadWriteOnce`，`storageClassName: premium-rwo`，dev 100Gi / prod 500Gi | StatefulSet 每 Pod 一个独立 PVC（`data-clickhouse-server-0` 等）；`premium-rwo` 为 GKE CSI PD Balanced/SSD 类存储类（按集群实际 StorageClass 为准），支持在线扩容 |
| 数据目录 | `/var/lib/clickhouse` 挂 PVC | 表数据、Keeper 协调日志/快照（Keeper 同样挂 `/var/lib/clickhouse`） |
| 只读根文件系统 | `readOnlyRootFilesystem: true` + `logs`/`run`/`tmp` emptyDir | 容器根只读，仅数据与临时目录可写；镜像内 `/etc/clickhouse-server` 通过 ConfigMap 只读挂载 |
| 安全上下文 | `runAsNonRoot: true`，uid/gid 101，`fsGroup: 101`，`seccompProfile: RuntimeDefault`，`allowPrivilegeEscalation: false`，`capabilities.drop: [ALL]` | 与官方镜像内 clickhouse 用户 uid 101 匹配；PVC 由 fsGroup 授权 |
| 资源 | dev requests 1 CPU / 4Gi，limits 3 CPU / 12Gi；prod requests 2 CPU / 8Gi，limits 6 CPU / 24Gi | `max_server_memory_usage_to_ram_ratio=0.8` 使 server 自限在 limit 的 80% 左右，避免 OOMKill |
| 调度 | `nodeSelector: workload=clickhouse`，toleration `workload=clickhouse:NoSchedule` | 独占 ClickHouse 节点池，与通用 Spot 节点池隔离（见 [`gke.tf`](../../../infra/gke.tf)） |
| 拓扑分布 | `topologySpreadConstraints: maxSkew 1, topologyKey kubernetes.io/hostname, whenUnsatisfiable ScheduleAnyway` | 尽量把副本分散到不同节点；生产节点池 `clickhouse_min_nodes ≥ 2` |
| 优先级 | `priorityClassName` 默认空 | 生产可配高优先级 PriorityClass 防止被低优先级 Pod 抢占资源 |
| 集群伸缩 | 节点池 `autoscaling` + `SURGE max_surge=1, max_unavailable=0` + `auto_repair/auto_upgrade` + 维护窗口 | 节点升级一次只替换一个节点并先增后减，配合 PDB 与多副本保证在线 |

### 4.8 可观测性：9363 `/metrics` 与 `PodMonitoring`

`configmap-server.yaml` 启用 `<prometheus>` 段（端口取 `server.metrics.port=9363`，path `/metrics`），生产 overlay 生成 [`podmonitoring.yaml`](../../../charts/clickhouse/templates/podmonitoring.yaml)：

```yaml
apiVersion: monitoring.googleapis.com/v1
kind: PodMonitoring
metadata:
  name: clickhouse-server
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: clickhouse
      app.kubernetes.io/instance: clickhouse
      app.kubernetes.io/component: server
  endpoints:
    - port: 9363
      interval: 30s
      path: /metrics
      timeout: 10s
```

前提是集群开启了 `monitoring_config.managed_prometheus.enabled = true`（[`gke.tf`](../../../infra/gke.tf) 已开启）。GMP 会给指标加前缀（如 `ClickHouseProfileEvents_FailedInsertQuery`、`ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay`、`ClickHouseMetrics_Query`），告警建议见 8.9。

### 4.9 可用性机制：探针、PDB、滚动升级

- **Readiness**：`clickhouse-client --user lakehouse --password "$CH_WRITER_PASSWORD" --query "SELECT 1"`，`initialDelaySeconds: 15`、`periodSeconds: 10`、`timeoutSeconds: 5`。就绪即代表 Keeper 会话已建立、表可服务（注意：如果 Keeper 不可用，server 可能启动但副本只读，探针仍可能通过——需要靠 `system.replicas.is_readonly` 告警补齐）。
- **Liveness**：同一个查询，初始延迟 60s，周期 20s，失败阈值 6（约 2 分钟）才重启，避免大批量 merge 或启动恢复期被误杀；`terminationGracePeriodSeconds: 180` 给停止接收、落盘、退出留时间。
- **Keeper 探针**：TCP 9181，readiness 初始 10s/周期 10s；liveness 初始 30s/周期 20s/阈值 6。
- **PDB**（生产，`minAvailable: 2` / 4 Pod）：限制**自愿驱逐**（`kubectl drain`、节点升级），保证每个 shard 至少还有 1 个副本。StatefulSet 自身的滚动更新本来就是**逐个 Pod、等 Ready 再下一个**（从最大序号开始），不依赖 PDB；两者共同覆盖「控制器更新」与「节点维护」两类中断。

```mermaid
gantt
    title 生产环境 2 shard × 2 replica 滚动升级（StatefulSet RollingUpdate）
    dateFormat  HH:mm
    axisFormat  %H:%M
    section server-3 (shard1 r1)
    旧 Pod 运行        :done, s3a, 00:00, 10m
    停止旧 Pod / 新 Pod 启动 + 探针 :crit, s3b, 00:10, 6m
    新 Pod Ready 并从同 shard 副本补齐缺失 part :active, s3c, 00:16, 5m
    section server-2 (shard1 r0)
    旧 Pod 运行        :done, s2a, 00:00, 21m
    替换 + Ready       :crit, s2b, 00:21, 6m
    section server-1 (shard0 r1)
    旧 Pod 运行        :done, s1a, 00:00, 27m
    替换 + Ready       :crit, s1b, 00:27, 6m
    section server-0 (shard0 r0)
    旧 Pod 运行        :done, s0a, 00:00, 33m
    替换 + Ready       :crit, s0b, 00:33, 6m
```

> 升级期间：每个 shard 任意时刻至少有一个副本在线（RollingUpdate 逐个替换 + PDB），Dataflow 写入通过 ILB 路由到仍就绪的 Pod；若某 Pod 正在重放复制日志，`is_readonly` 可能短暂为 1，`system.replicas` 与 `absolute_delay` 需重点观察。

### 4.10 dev 与 prod 的 values 差异（overlay 机制）

```bash
# 渲染差异，直观看到叠加后的资源清单
helm template clickhouse charts/clickhouse > /tmp/render-dev.yaml
helm template clickhouse charts/clickhouse -f charts/clickhouse/values-prod.yaml > /tmp/render-prod.yaml
diff -u /tmp/render-dev.yaml /tmp/render-prod.yaml | less
```

| 配置项 | `values.yaml`（dev） | `values-prod.yaml`（overlay） | 影响 |
| --- | --- | --- | --- |
| `server.shards × replicas` | 1 × 1 = 1 Pod | 2 × 2 = 4 Pod | 水平扩展写/查询并行；每 shard 2 副本高可用 |
| `keeper.replicas` | 1 | 3 | 容忍 1 Keeper 节点故障 |
| `keeper.storage` / 资源 | 10Gi；200m–1 CPU，512Mi–1Gi | 20Gi；500m–2 CPU，1Gi–2Gi | 更多日志/快照与更高吞吐 |
| `server.storage` | 100Gi | 500Gi | 90 天热数据容量 |
| `server.resources` | requests 1/4Gi，limits 3/12Gi | requests 2/8Gi，limits 6/24Gi | 更大内存支撑 `FINAL`、聚合、合并 |
| `service.loadBalancerSourceRanges` | 空（不限制） | `10.0.0.0/8` | ILB 仅 VPC 内来源 |
| `podDisruptionBudget` | 关闭 | 开启，`minAvailable: 2` | 节点维护时保持每 shard 至少 1 副本 |
| `metrics.podMonitoring` | 关闭 | 开启（30s / 10s） | 托管 Prometheus 抓取 |
| `helm-install` 注入 | `serviceAccount.gcpServiceAccount`（Makefile 始终传入） | 同左 | Workload Identity 绑定 |

### 4.11 完整请求路径：从 Dataflow worker 到 ClickHouse HTTP 8123

```mermaid
sequenceDiagram
    autonumber
    participant PS as Pub/Sub 订阅
    participant DF as Dataflow worker<br/>ClickHouseWriter.setup()
    participant SM as Secret Manager<br/>lakehouse-dev-clickhouse-password
    participant LB as GKE Internal LB<br/>svc clickhouse:8123
    participant NP as NetworkPolicy<br/>10.0.0.0/8 → 8123
    participant CH0 as clickhouse-server-0<br/>HTTP 8123
    participant CK as Keeper 集群
    participant CH2 as 其他 shard / 副本

    PS->>DF: 拉取事件消息
    DF->>DF: ParseFn 校验 + shard_event(crc32(event_id) % clickhouse_shards)
    DF->>DF: 4s FixedWindow + GroupIntoBatches(5000, 2s)
    DF->>SM: setup() 时按 --clickhouse_secret 读取 latest 版本密码（SA: lakehouse-streaming）
    SM-->>DF: 密码
    DF->>DF: clickhouse_connect.get_client(host=ILB_IP, port=8123, user=lakehouse, ...)
    DF->>LB: POST /?query=INSERT INTO lakehouse.events ...（HTTP，NewClickHouse JSON/压缩格式）
    LB->>CH0: 转发到就绪的 server Pod（L4 负载均衡）
    NP-->>CH0: 源 IP 在 10.0.0.0/8 且目标端口 8123 → 放行（否则丢弃）
    CH0->>CH0: 认证 lakehouse（CH_WRITER_PASSWORD from_env）→ 解析 INSERT
    CH0->>CH0: Distributed 引擎按 rand() 将 block 拆分到各 shard
    CH0->>CH2: 经 9000 端口写入其他 shard 的本地表副本（internal_replication=true → 每 shard 一个副本）
    CH2-->>CH0: 写入确认（insert_distributed_sync=1 时等待全部 shard 落盘并写 Keeper 日志）
    CH0->>CK: 写复制日志条目（本 shard 本地 replica）
    CH0-->>DF: HTTP 200（batch 完成，可立即查询）
    CK-->>CH2: 同 shard 另一副本拉取日志并复制 part（9009）
```

关键点回顾：

1. **HTTP 端口 8123** 是唯一对外数据面；native 9000 主要通过 ILB/集群内提供，两者都由同一 Service 暴露。
2. `clickhouse-connect` 默认走 HTTP 接口，连接在每个 Dataflow worker 的 `setup()` 中复用（见 5.5），并设置 `connect_timeout=10`、`send_receive_timeout=60`。
3. Dataflow worker 的 SA（`lakehouse-streaming`）拥有写入密码 Secret 的 `secretAccessor` 权限，**没有**读账号密码与 Keeper 的权限；ClickHouse Pod 的 GSA（`lakehouse-clickhouse`）通过 Workload Identity 仅获得 lake 桶 `objectViewer`，Pod 本身不访问 Secret Manager（密码经 K8s Secret 环境变量注入）。
4. `insert_distributed_sync=1` 使 HTTP 响应代表「各 shard 已落盘」，因此 `make smoke` 后几秒即可查；代价是写入延迟随 shard 数与网络抖动上升，见 5.3。

### Lab 4：部署排障演练（只读检查 + 安全的滚动重启）

```bash
# 1) 渲染并检查关键资源（不改变集群）
helm template clickhouse charts/clickhouse -f charts/clickhouse/values-prod.yaml \
  --set serviceAccount.gcpServiceAccount=lakehouse-clickhouse@${PROJECT_ID}.iam.gserviceaccount.com \
  | grep -E 'kind:|name: clickhouse|replicas:|value: "|storage:' | head -80

# 2) 查看 Pod 与 PVC 绑定关系、Pod 所在节点与序号映射
kubectl -n lakehouse get pods -o wide
kubectl -n lakehouse get pvc

# 3) 查看 Pod 内进程环境（验证 macros 来源与密码来自 Secret，不显示明文）
kubectl -n lakehouse exec clickhouse-server-0 -- bash -c 'echo CH_SHARD=$CH_SHARD CH_REPLICA=$CH_REPLICA; env | grep -c PASSWORD'

# 4) 查看合并后的集群配置与宏
kubectl -n lakehouse exec clickhouse-server-0 -- \
  ls -l /etc/clickhouse-server/config.d /etc/clickhouse-server/users.d
ch --query "SELECT macro, substitution FROM system.macros"
ch --query "SELECT cluster, shard_num, replica_num, host_name FROM system.clusters WHERE cluster='lakehouse' ORDER BY shard_num, replica_num"

# 5) 模拟一次滚动重启（开发环境执行；生产请在低峰并观察 is_readonly / absolute_delay）
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse rollout status statefulset/clickhouse-server --timeout=10m
kubectl -n lakehouse get pods -w   # 观察按序号逐个替换、Ready 后才继续
```

**预期观察**：`system.macros` 返回 `shard=0`、`replica=0`、`cluster=lakehouse`（dev）；`helm template` 的 prod 输出包含 4 个 server 副本的 `remote_servers` 与 3 个 Keeper 节点；`rollout restart` 时 Pod `clickhouse-server-0` 被重建为新名字同名 Pod（StatefulSet 保持序号），PVC 不变，数据保留。若生产集群已有数据，滚动重启后需在另一副本上确认没有只读或复制队列堆积。

### 本篇官方参考

- 配置系统：[Configuration Files](https://clickhouse.com/docs/operations/configuration-files)、[Server Settings](https://clickhouse.com/docs/operations/server-configuration-parameters/settings)
- 复制：[Data Replication](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication)
- Keeper：[ClickHouse Keeper](https://clickhouse.com/docs/guides/sre/keeper/clickhouse-keeper)
- 分布式表与集群：[Distributed](https://clickhouse.com/docs/engines/table-engines/special/distributed)、[cluster / clusterAllReplicas](https://clickhouse.com/docs/sql-reference/table-functions/cluster)
- Prometheus 接口：[Prometheus 集成](https://clickhouse.com/docs/integrations/prometheus)、[Server Settings（prometheus 段）](https://clickhouse.com/docs/operations/server-configuration-parameters/settings)
- GKE 概念：Internal LoadBalancing（`https://cloud.google.com/kubernetes-engine/docs/how-to/internal-load-balancing`）、Workload Identity（`https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity`）、GKE 托管 Prometheus / PodMonitoring（`https://cloud.google.com/stackdriver/docs/managed-prometheus/setup-managed`）、NetworkPolicy（`https://cloud.google.com/kubernetes-engine/docs/how-to/network-policy`）
- Kubernetes：StatefulSet（`https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/`）、PodDisruptionBudget（`https://kubernetes.io/docs/tasks/run-application/configure-pdb/`）

### 本章自测

<details>
<summary>1. 为什么 Keeper 和 Server 的 StatefulSet 都用 `podManagementPolicy: Parallel`？</summary>

Keeper 需要 3 个 Pod 同时启动才能形成 Raft 多数派；若用默认 OrderedReady，第 1 个 Pod 会因没有多数派而永远 NotReady，阻塞后续 Pod 创建。Server 用 Parallel 可以让各副本同时启动、各自向 Keeper 注册并加入复制组，加快恢复与扩容。
</details>

<details>
<summary>2. `internal_replication=true` 的作用是什么？</summary>

Distributed 表向每个 shard 写入时只选择一个副本写入，实际的数据复制由该 shard 上的 ReplicatedMergeTree 通过 Keeper 完成。这避免了向同一 shard 的所有副本重复写入造成的数据重复、锁冲突与网络放大。
</details>

<details>
<summary>3. 生产环境 4 个 server Pod，PDB `minAvailable: 2`，节点池升级 `max_unavailable=0, max_surge=1`，能保证什么？</summary>

节点升级先创建新节点再优雅驱逐旧节点上的 Pod；PDB 保证任何时刻至少 2 个 server Pod 可用（每个 shard 尽量保留一个副本），配合每 shard 2 副本与滚动更新逐个替换，避免两个副本同时不可用。
</details>

<details>
<summary>4. 端口 9363 的指标如何被采集？有哪些潜在坑？</summary>

`config.xml` 在 9363 暴露 `/metrics`；生产 overlay 创建 PodMonitoring（30s 抓取、10s 超时），由 GKE 托管 Prometheus 采集；前提是集群开启 managed_prometheus。潜在坑：NetworkPolicy 未显式放行 9363（需验证抓取目标健康）、Pod 重启后 selector 仍匹配、监控中指标名带 `ClickHouse...` 前缀。
</details>

<details>
<summary>5. 为什么 `users-default.xml` 要用 `replace="replace"`？</summary>

ClickHouse 合并多份配置时对同名子元素默认是递归合并；镜像默认 `networks` 含 `::/0`，若不替换，会把本机的 127.0.0.1 追加到允许列表中而**无法移除** `::/0`，导致 default 用户仍可被远程访问。
</details>

---

## 第 5 章 写入路径与摄取：批量、Distributed、幂等与复制队列

> ClickHouse 的写入哲学是「**大批量、少批次、只追加**」。本章先讲一次 INSERT 在单机与集群内如何变成 part 并复制，再逐行解读本仓库的 Dataflow 写入实现。

### 5.1 一次 INSERT 的完整生命周期

```mermaid
sequenceDiagram
    autonumber
    participant App as 写入客户端<br/>（clickhouse-connect / clickhouse-client）
    participant LB as ILB / 本地 9000
    participant Coord as 接收节点<br/>（Distributed 表 events）
    participant S0 as shard 0 选中副本<br/>events_local
    participant S1 as shard 1 选中副本<br/>events_local
    participant K as Keeper
    participant R0 as shard 0 另一副本

    App->>LB: INSERT INTO lakehouse.events (5000 行)
    LB->>Coord: 请求落到某个 server Pod
    Coord->>Coord: 解析、校验列类型、按 block 切分
    Coord->>S0: 按 rand() 拆分部分行 → 写 shard 0 的一个副本
    Coord->>S1: 其余行 → 写 shard 1 的一个副本
    S0->>S0: 按分区排序 → 每分区写一个新 part（level 0）+ checksums
    S0->>K: 提交 part 元数据 + 复制日志条目（block id 用于去重）
    K-->>S0: 提交成功
    S1->>K: 同上（独立 shard 的复制路径）
    K-->>R0: 日志条目（GET_PART）
    R0->>S0: 9009 interserver 拉取 part 文件
    R0->>K: 更新 /replicas/1 元数据
    S0-->>Coord: 写入成功
    S1-->>Coord: 写入成功
    Coord-->>App: HTTP 200 / 原生协议 ACK（insert_distributed_sync=1 时等待所有 shard）
```

### 5.2 批量写入与 Part 创建压力：为什么「一次插一行」会杀死 ClickHouse

每个 INSERT 的每个分区生成一个新 part；后台 merge 需要持续把这些小 part 合并。当写入速度（part/秒）超过 merge 能力时：

- 单分区 part 数达到 `parts_to_delay_insert`（默认 **150**）→ 对该表的 INSERT 被**主动限速**（delay）；
- 达到 `parts_to_throw_insert`（默认 **300**）→ INSERT 直接**失败**：`Too many parts (N). Merges are processing significantly slower than inserts`；
- 同时 Keeper 元数据、文件句柄、SQL 规划开销都随 part 数上升，`FINAL` 与查询都会变慢。

**批量写入的实践数值**：

| 参数 | 建议 | 本仓库对应 |
| --- | --- | --- |
| 每批行数 | 1 万–10 万行/批（小事件），或按内存 10–100 MB/批 | Dataflow `clickhouse_batch_size=5000`，窗口 4s + 最多缓冲 2s |
| 每批频率 | 每秒不超过数次到数十次（按分区）；总写入速率 = 批大小 × 批频率 | 2s 缓冲相当于每个分片键最多 0.5 批/秒 |
| 单次插入大小 | 建议 ≥ `max_insert_block_size` 的合理分数；避免 1 行/批 | `insert_distributed_sync=1` 单批受 60s 超时约束 |
| 增大批量 | 调大 `--clickhouse_batch_size` 或窗口 | 见 [`Makefile`](../../../Makefile) `STREAM_ARGS` 与 `ingest.py` 参数 |
| 备用削峰 | `async_insert=1, wait_for_async_insert=1`（服务端攒批） | 本仓库当前未启用，见 5.4 |

**观察 part 健康状况**（运维手册同款）：

```sql
-- 每个分区活跃 part 数与大小（Top 20）
SELECT table, partition, count() AS parts, sum(rows) AS rows,
       formatReadableSize(sum(bytes_on_disk)) AS size_on_disk
FROM system.parts
WHERE active AND database = 'lakehouse'
GROUP BY table, partition
ORDER BY parts DESC
LIMIT 20;

-- 正在进行的 merge
SELECT database, table, partition_id, round(elapsed, 1) AS elapsed_s,
       round(progress, 2) AS progress, merge_type,
       num_parts, formatReadableSize(total_size_bytes_compressed) AS total_size
FROM system.merges
ORDER BY elapsed DESC;

-- 插入被延迟/拒绝的原因可从 part_log 和 server 日志观察
SELECT event_time, event_type, partition_id, rows, size_in_bytes, error
FROM system.part_log
WHERE database = 'lakehouse' AND event_type IN ('NewPart', 'MergeParts', 'RemovePart')
ORDER BY event_time DESC
LIMIT 20;
```

### 5.3 Distributed 写入的关键设置

本仓库 Distributed 表定义：

```sql
CREATE TABLE lakehouse.events ON CLUSTER lakehouse
AS lakehouse.events_local
ENGINE = Distributed(lakehouse, lakehouse, events_local, rand());
```

| 设置 | 当前值/默认 | 含义 | 建议 |
| --- | --- | --- | --- |
| `insert_distributed_sync` | 本仓库写入显式设为 `1`；默认 `0` | `1`：等待数据写入所有 shard 后才返回；`0`：先写本地 distributed 缓冲目录，后台异步转发 | 需要「返回即可查」用 `1`；高吞吐/回灌时可临时 `0` 或 `async_insert`，但要监控发送队列目录大小 |
| `insert_distributed_timeout` | 默认 0（不超时） | 等待远端 shard 写入的超时秒数 | 配合 `send_receive_timeout=60` 使用；超时可能导致部分 shard 成功、部分失败 → 重试 + Replacing 幂等 |
| sharding key | `rand()` | 每行随机分配到 shard，尽量均匀 | 若需要按 `event_id` 去重聚合到固定 shard 可换 `cityHash64(event_id)`；注意均衡性与扩 shard 时的重分布 |
| `internal_replication` | `true`（config.xml） | 每 shard 只写一个副本 | 保持 `true`；`false` 会向所有副本重复写，浪费且制造复制冲突 |
| `insert_quorum` | 未设置（默认 0，仅对 Replicated 表） | N>0 时要求写入至少 N 个副本才返回，保证更强持久性 | 写少读多且不能丢数据的关键表可评估 `insert_quorum=2`（代价：延迟、可用性要求更高） |
| `insert_deduplicate` | Replicated 表默认 `1` | 对相同 block 的重复 INSERT 通过 Keeper block_id 去重（窗口 `replicated_deduplication_window=100`） | 保持默认；重试写入内容相同即可幂等 |
| `max_distributed_connections` / `distributed_connections_pool_size` | 默认 | 发往各 shard 的连接池大小 | shard 多或写入并发高时按 `system.clusters` 规模评估 |
| `load_balancing` | 默认 `random` | 同 shard 内选哪个副本接收写/读 | 读可在 reader 会话中设 `load_balancing='nearest_hostname'`/`in_order` 优化 |

> **本仓库的容易误解点**：[`transforms.py`](../../../pipelines/streaming/transforms.py) 的 `shard_key(event_id, 64)` 与 `ingest.py` 的 `ClickHouseShardKey` + `GroupIntoBatches.WithShardedKey` **只决定 Dataflow 侧如何分组/并行批量写入**（稳定 CRC32 分桶，便于 beam 的 keyed state 与 `WithShardedKey` 扩展），它**不决定**行最终落在哪个 ClickHouse shard——因为 Distributed 表的分片键是 `rand()`，每批行进入 ClickHouse 后会再次随机拆分到各 shard。若希望 Dataflow 与 ClickHouse 分片一致（减少每批的跨界拆分），应把 Distributed 表分片键改为与 `shard_key` 同算法的 `cityHash64(event_id)` 或对应的取模表达式（需与 `clickhouse_shards` 对齐）。

### 5.4 `async_insert`：让服务端替你攒批

对于 HTTP 接口的小批量写入，ClickHouse 支持异步插入：服务端把多个小 INSERT 缓存到内存，达到大小/时间阈值后合并成一个大 part 写入。

```sql
-- 会话/查询级设置（也可写在 clickhouse-connect settings 中或用户 profile）
SET async_insert = 1;
SET wait_for_async_insert = 1;          -- 1：等待服务端落盘后才返回（保证返回即可查）；0：立即返回但可能丢/延迟可见
-- SET async_insert_max_data_size = 10485760;     -- 攒批阈值（字节，默认约 10MB）
-- SET async_insert_busy_timeout_ms = 200;        -- 攒批最长等待（毫秒，以 26.3 system.settings 为准）
```

适用与不适用：

- ✅ 大量客户端/边缘程序只能发小批量（几十到几百行），且对「返回即可查」要求不高。
- ⚠️ 本仓库 Dataflow 已经做 4s + 2s 的显式攒批，且要求 `insert_distributed_sync=1` 后立即可查；再叠加 `async_insert` 会把延迟从秒级拉高且与 Distributed 语义叠加更复杂，**当前不建议在流式主链路启用**；可在回灌（`operations.md` §3 提到可临时关闭 `insert_distributed_sync`）或小客户端场景使用。
- 不适用于 `INSERT INTO ... SELECT` 与包含 `SETTINGS` 冲突的特殊场景；每个客户端需要保持连接复用。

### 5.5 逐行解读本仓库的流式写入实现

入口：[`pipelines/streaming/ingest.py`](../../../pipelines/streaming/ingest.py)，参数由 [`Makefile`](../../../Makefile) 的 `STREAM_ARGS` 组装（`--clickhouse_host=$(CLICKHOUSE_HOST)`、`--clickhouse_port=8123`、`--clickhouse_database=lakehouse`、`--clickhouse_table=events`、`--clickhouse_user=lakehouse`、`--clickhouse_secret=lakehouse-<env>-clickhouse-password`、`--clickhouse_window_seconds=4`、`--clickhouse_batch_size=5000`、`--clickhouse_max_buffering_seconds=2.0`）。

```python
# 1) 解析与校验：失败走 dead_letter 侧输出到 GCS，不阻塞主链路
parse = pipeline | "ReadPubSub" >> ReadFromPubSub(subscription=...) \
                 | "Parse" >> beam.ParDo(ParseFn()).with_outputs("dead_letter", main="parsed")

# 2) ClickHouse 分支：4s 固定窗口 → 按 64 个分片键分组 → 聚合批次 → 写入
(
    events
    | "ClickHouseWindow" >> beam.WindowInto(FixedWindows(4))
    | "ClickHouseShardKey" >> beam.Map(shard_event, num_shards=64)   # (crc32(event_id)%64, event)
    | "ClickHouseBatch" >> beam.GroupIntoBatches.WithShardedKey(
          batch_size=5000, max_buffering_duration_secs=2.0)
    | "WriteClickHouse" >> beam.ParDo(ClickHouseWriter(
          host="<ILB IP>", port=8123, database="lakehouse", table="events",
          username="lakehouse", project=..., secret_id="lakehouse-dev-clickhouse-password"))
)
```

```python
# 3) 每个 Dataflow worker 复用连接，密码按需从 Secret Manager 读取 latest 版本
class ClickHouseWriter(beam.DoFn):
    def setup(self):
        import clickhouse_connect
        password = self._password
        if not password and self._secret_id:
            from google.cloud import secretmanager
            sm_client = secretmanager.SecretManagerServiceClient()
            name = f"projects/{self._project}/secrets/{self._secret_id}/versions/latest"
            password = sm_client.access_secret_version(name=name).payload.data.decode("utf-8").strip()
        self._client = clickhouse_connect.get_client(
            host=self._host, port=self._port, username=self._username,
            password=password, database=self._database,
            connect_timeout=10, send_receive_timeout=60)

    def process(self, element):
        _, events = element
        rows = [(e["event_id"], e["event_type"], e["ts"], e["source"], e["payload"]) for e in events]
        if rows:
            self._client.insert(self._table, rows,
                                column_names=["event_id", "event_type", "ts", "source", "payload"],
                                settings={"insert_distributed_sync": 1})
```

设计要点与评价：

| 设计 | 说明 | 生产建议 |
| --- | --- | --- |
| 4s 窗口 + `GroupIntoBatches(5000, 2s)` | 在延迟（秒级可查）与批量大小（避免小 part）间折中；`max_buffering_duration_secs=2` 让小流量时也能及时 flush | 流量上升时增大 `batch_size` 到 2 万–5 万；窗口/缓冲按 part 数量与写入延迟平衡 |
| 仅传 5 列 | `ingested_at` 由 ClickHouse `DEFAULT now64(3)` 生成，避免依赖 worker 时钟；版本列单调来自 server 时钟 | 多 worker 时钟不一致时这一点很重要 |
| `insert_distributed_sync=1` | 返回即可查，契合 `make smoke` 与秒级看板 | 高吞吐时评估关闭并监控 Distributed 发送队列（`system.distribution_queue`） |
| `clickhouse-connect` 连接复用 | `setup()` 每 worker 一次，`insert()` 默认 LZ4 压缩（可通过 `compression=` 调整） | 升级 `clickhouse-connect` 锁定版本（当前 `1.14.0`），经 `pip-audit` 门禁 |
| 密码从 Secret Manager `latest` 读取 | 不在命令行暴露明文；由 `lakehouse-streaming` SA 的 `secretAccessor` 权限控制 | 轮换后需重启 Dataflow 作业使 worker 重新读取（[`operations.md`](../../operations.md) §5） |
| 解析失败 → GCS deadletter | 坏数据不阻塞主链路；Pub/Sub 订阅还有 5 次重试后的 DLQ | 监控 GCS deadletter 前缀与 DLQ 积压告警 |
| `shard_key` 仅用于 Dataflow 分组 | 见 5.3 说明；实际 shard 由 `rand()` 决定 | 如需对齐，修改 Distributed sharding key |

### 5.6 at-least-once 投递下如何做到幂等

Dataflow + Pub/Sub 的默认语义是 at-least-once：worker 重试、作业重启、Dataflow 更新都可能让同一批事件被写入两次或多次。本仓库用**两层幂等**兜底：

```mermaid
flowchart TD
    E["同一条事件被重复投递/重试"] --> A{"写入路径"}
    A -->|"同一 block 内容完全相同<br/>且重试落在 dedup 窗口内"| B["Replicated 表基于 Keeper block_id 去重<br/>（insert_deduplicate=1，窗口 100 个 block）"]
    A -->|"不同批次包含相同 event_id<br/>或超出窗口/内容分块不同"| C["产生重复行（不同 part 或同 part）"]
    C --> D["后台 merge：ReplacingMergeTree(ingested_at)<br/>同 (event_type, ts, event_id) 保留 ingested_at 最大的行"]
    C --> E["查询时：FINAL / argMax 按 event_id 去重"]
    B --> F["结果：无重复"]
    D --> F
    E --> F
```

- **第一层（block 级）**：Replicated 表默认 `insert_deduplicate=1`，对「相同 block 内容」在最近 `replicated_deduplication_window`（默认 100）个 block 内去重。它只能防「完全相同的一批数据原样重试」，无法处理 Dataflow 重新分组后 batch 内容不同的重放。
- **第二层（行级最终一致）**：`ORDER BY (event_type, ts, event_id)` 相同即视为同一事件，`ReplacingMergeTree(ingested_at)` 在 merge 时保留最新版本；查询精确去重用 `FINAL` 或 `argMax`。
- **语义边界**：如果同一 `event_id` 被上游以**不同 `event_type`/`ts`** 重发，会被视为不同排序键而无法去重——事件契约（[`README.md`](../../../README.md) 数据契约）要求 `event_id` 对应不变的事件内容，这正是幂等成立的前提。

### 5.7 写入错误、重试与背压

- **Dataflow 侧**：`ClickHouseWriter.process` 中 `insert()` 抛异常时，Beam 会重试该 bundle；持续失败会让作业进入错误/卡顿状态，Pub/Sub 消息不 ack → 订阅积压上升（触发 [`operations.md`](../../operations.md) §2 的 backlog 告警）。
- **连接层**：`connect_timeout=10` 控制建连，`send_receive_timeout=60` 控制单次请求读写；`insert_distributed_sync=1` 下若某 shard 慢，整批会等待直至超时。超时时可能部分 shard 已成功：重试由 Replacing 幂等兜底。
- **背压表现与处置**：
  - `system.distribution_queue`（写 Distributed 异步目录）或 `system.replicas.queue_size` 增长 → 写入链路变慢；
  - `ClickHouseProfileEvents_FailedInsertQuery` > 0、Dataflow `ClickHouseWriter` 步骤错误 → 按 8.10 Playbook 排查 Keeper/磁盘/too many parts；
  - 上游突发：Pub/Sub 保留消息（默认 7 天），Dataflow 自动扩 worker 到 `max_num_workers`（Makefile 默认 `STREAM_MAX_WORKERS=2`，生产按吞吐调大），ClickHouse 侧加 shard/节点。
- **改进方向（超出当前仓库范围）**：区分可重试错误（超时/5xx）与不可重试错误（认证/表不存在/类型错误）；对持续失败批次做有界重试后写入独立死信；为写入 step 增加延迟/错误率指标。

### 5.8 复制队列：Keeper 驱动的异步复制

```mermaid
stateDiagram-v2
    [*] --> Inserted: INSERT 在收到请求的副本本地落盘
    Inserted --> Logged: 向 Keeper 提交复制日志条目<br/>（GET_PART / MERGE_PARTS / DROP_RANGE ...）
    Logged --> Queued: 其他副本发现 log_max_index > log_pointer<br/>拉取条目加入本地复制队列
    Queued --> Fetching: 通过 interserver HTTP（9009）从源副本拉取 part
    Fetching --> Executed: 校验 checksums、原子替换为活跃 part，更新 log_pointer
    Fetching --> Error: 源副本不可达 / checksum 不一致 / 磁盘满
    Error --> Queued: 指数退避重试
    Executed --> [*]: absolute_delay 归零
    Logged --> ReadOnly: Keeper 会话过期或丢失多数派
    ReadOnly --> Logged: Keeper 恢复，重建会话并重放队列
```

- 复制是**拉模式**：写入副本只负责提交日志，其他副本主动拉取并执行；因此不存在「主节点」概念，任意副本都可写（`system.replicas.is_leader` 只与后台 merge 调度选主相关，与写入无关）。
- 复制延迟指标：`system.replicas.absolute_delay`（秒）、`log_max_index - log_pointer`、`queue_size`。生产告警阈值可设为 `absolute_delay > 60s` 持续一段时间、`queue_size > 100` 等（结合 8.9）。
- `insert_quorum` 不设置时，写入一个副本成功即返回，其他副本异步追上；这也是「多副本不丢数据」但可能读到旧副本的原因（`load_balancing` 默认 random，读可能落到略落后的副本；本仓库 `Distributed` 读默认跳过不可用副本，但对读取副本的选择不做强一致保证）。

### Lab 5：观察小批量写入、重复事件、FINAL 与复制队列

```bash
# 1) 建一张复制表（与仓库表同构）用于实验
ch --multiquery --query "
CREATE DATABASE IF NOT EXISTS training ON CLUSTER lakehouse;
CREATE TABLE IF NOT EXISTS training.events_lab ON CLUSTER lakehouse
(
  event_id String,
  event_type LowCardinality(String),
  ts DateTime64(3,'UTC'),
  source LowCardinality(String),
  payload String,
  ingested_at DateTime64(3,'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/training/events_lab','{replica}', ingested_at)
PARTITION BY toYYYYMM(ts)
ORDER BY (event_type, ts, event_id)
TTL toDateTime(ts) + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192;"

# 2) 模拟 3 次小批插入（每次 100 行），观察 part
for i in 1 2 3; do
  ch --query "INSERT INTO training.events_lab (event_id,event_type,ts,source,payload)
              SELECT concat('e-', toString($i*1000 + number)), 'page_view',
                     now64(3) - INTERVAL number SECOND, 'web', '{}'
              FROM numbers(100)"
done
ch --query "SELECT name, level, rows FROM system.parts
            WHERE database='training' AND table='events_lab' AND active ORDER BY name"

# 3) 重复投递同一批事件（模拟 at-least-once），FINAL 去重
ch --query "INSERT INTO training.events_lab (event_id,event_type,ts,source,payload)
            SELECT event_id, event_type, ts, source, payload FROM training.events_lab LIMIT 100"
ch --query "SELECT count() AS raw FROM training.events_lab"
ch --query "SELECT count() AS deduped FROM training.events_lab FINAL"
ch --query "SELECT count() AS deduped_partitioned FROM training.events_lab FINAL
            SETTINGS do_not_merge_across_partitions_select_final=1"

# 4) 复制状态与复制队列
ch --query "SELECT database, table, is_readonly, queue_size, absolute_delay,
                   total_replicas, active_replicas, log_max_index, log_pointer
            FROM system.replicas WHERE database='training' FORMAT Vertical"
ch --query "SELECT * FROM system.replication_queue LIMIT 10 FORMAT Vertical"

# 5) 合并后再看（仅实验表；生产不要随意 OPTIMIZE FINAL 大表）
ch --query "OPTIMIZE TABLE training.events_lab FINAL"
ch --query "SELECT count() FROM training.events_lab"
```

**预期观察**：3 次插入生成 3 个 level 0 part（同月分区）；重复插入后不带 `FINAL` 的 `count()` 可能为 400（或 300，取决于是否触发 block 去重），带 `FINAL` 应为 300；`system.replicas` 中 dev 环境 `total_replicas=1, active_replicas=1, is_readonly=0`，`queue_size=0`，生产 2 副本时为 2/2。`OPTIMIZE FINAL` 之后不带 `FINAL` 也回到 300，且 part 合并为 1 个 level ≥2 的 part。

### 本篇官方参考

- Distributed 引擎与写入设置：[Distributed](https://clickhouse.com/docs/engines/table-engines/special/distributed)
- Data replication 与去重：[Data Replication](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication)
- 插入相关设置：[Session Settings](https://clickhouse.com/docs/operations/settings/settings)（`async_insert`、`insert_distributed_sync`、`insert_quorum`、`insert_deduplicate`）
- Python 客户端：[Python Integration（clickhouse-connect）](https://clickhouse.com/docs/integrations/python)
- 系统表：[replication_queue](https://clickhouse.com/docs/operations/system-tables/replication_queue)、[distribution_queue](https://clickhouse.com/docs/operations/system-tables/distribution_queue)、[part_log](https://clickhouse.com/docs/operations/system-tables/part_log)、[merges](https://clickhouse.com/docs/operations/system-tables/merges)

### 本章自测

<details>
<summary>1. 为什么「每条消息执行一次 INSERT」在 ClickHouse 上不可行？本仓库如何避免？</summary>

每次 INSERT 每个分区生成一个 part，小批量高频写入会让 part 数超过 `parts_to_delay_insert`/`parts_to_throw_insert`，触发限速或 `Too many parts` 错误并压垮 merge。本仓库在 Dataflow 用 4s 窗口 + 2s 最大缓冲 + `GroupIntoBatches(5000)` 聚合成批，再以 `insert_distributed_sync=1` 写入。
</details>

<details>
<summary>2. `insert_distributed_sync=1` 的收益与代价是什么？</summary>

收益：INSERT 返回时数据已写入所有 shard 的本地表副本，马上可查（秒级看板、`make smoke` 依赖）。代价：延迟取决于最慢 shard 和网络，任一 shard 慢/不可用会拖慢或失败整批写入；吞吐高时可考虑关闭并监控 `system.distribution_queue`，失败重试由幂等兜底。
</details>

<details>
<summary>3. 同一个 event 被写了两次，一定不会重复计数吗？</summary>

不保证。去重发生在 merge（最终一致），查询时必须用 `FINAL`/`argMax` 才能保证当前精确；此外若重放改变了 batch 分组导致 block 内容不同，Replicated 的 block 级去重也无法识别。同一 `event_id` 若被重发时 `event_type`/`ts` 不同，排序键不同，Replacing 也视为不同行。
</details>

<details>
<summary>4. Dataflow 的 `shard_key(event_id, 64)` 决定了 ClickHouse 分片吗？</summary>

不决定。它只用于 Beam 侧按 key 分组/批量与并行；`lakehouse.events` 是 `Distributed(..., rand())`，行进入 ClickHouse 后由 `rand()` 随机分配到各 shard。若需对齐，需要把 Distributed 的 sharding key 改为与 Dataflow 相同的哈希算法。
</details>

<details>
<summary>5. 如何判断复制是否落后？看哪些列？</summary>

`system.replicas` 的 `is_readonly`、`is_session_expired`、`queue_size`、`absolute_delay`、`log_max_index`、`log_pointer`、`active_replicas/total_replicas`；落后时 `absolute_delay` 持续增大、`log_max_index - log_pointer` 增大、`queue_size` 堆积。再看 `system.replication_queue` 定位是 GET_PART 还是 MERGE_PARTS 卡住。
</details>

---

## 第 6 章 查询工程与优化：从 EXPLAIN 到内存与配额

> 优化的目标不是「调参数」，而是**减少读取的 granule 数、part 数、列数与网络传输量**。本章按「读多少 → 怎么读 → 怎么算 → 怎么传 → 怎么控内存」的顺序展开。

### 6.1 一条 SELECT 在 ClickHouse 内部如何执行

```mermaid
flowchart LR
    SQL["SQL 文本<br/>（新 Analyzer 解析）"] --> AST["AST → Query Tree<br/>（类型推导/常量折叠）"]
    AST --> OPT["查询优化<br/>谓词下推、PREWHERE 选择、分区裁剪、<br/>主键/跳数索引裁剪、JOIN 重排、FINAL 归并"]
    OPT --> PLAN["Query Plan<br/>ReadFromMergeTree → Filter → Aggregating → Sorting → Limit"]
    PLAN --> PIPE["Pipeline 执行<br/>多线程、向量化、按 granule 流式处理"]
    PIPE --> STORAGE["Storage MergeTree：<br/>按分区 → 按主键区间选 granule → 按列读取 .bin/.mrk2"]
    STORAGE --> AGG["聚合/排序/Join（可溢写磁盘）"]
    AGG --> OUT["结果输出 / 返回 Distributed 协调节点汇总"]
```

- 新 Analyzer（`allow_experimental_analyzer=1`，在 26.3 已是默认路径并持续成为唯一实现方向）把传统 query plan 优化与基于 AST 的优化结合，支持更完整的子查询、别名与谓词下推；遇到新旧行为差异时可用 `EXPLAIN QUERY TREE` 观察。
- 执行是**列式 + 向量化 + 流式**的：每个线程处理若干 granule 的 block（默认 `max_block_size=65409` 行左右，视版本），聚合状态在内存增量更新，没有「先把全表读进内存」这一步（除非超大聚合/排序触发溢写或 OOM）。
- 对 `Distributed` 表：协调节点把查询改写为发往各 shard 的子查询，各 shard 先做局部聚合/过滤，协调节点再做最终聚合；避免 `SELECT *` 把明细拉回协调节点（见 6.8）。

### 6.2 EXPLAIN 家族：读懂执行计划

| 语句 | 看什么 | 本课程用法 |
| --- | --- | --- |
| `EXPLAIN SELECT ...` / `EXPLAIN PLAN` | 逻辑计划树：读表、过滤、聚合、排序 | 确认是否有不必要的排序/全表读取 |
| `EXPLAIN SYNTAX SELECT ...` | 经过 AST 优化重写后的 SQL | 看谓词是否被下推、`IN` 是否改写、`PREWHERE` 是否生成 |
| `EXPLAIN QUERY TREE SELECT ...` | 查询树（含列解析、下推后的过滤位置） | 排查复杂子查询/别名/CTE 行为 |
| `EXPLAIN AST SELECT ...` | 语法树 | 调试 SQL 解析与改写 |
| `EXPLAIN PIPELINE SELECT ...` | 执行管道（线程数、算子、`Resize`/`Aggregating` 步骤） | 观察并行度与数据流形态 |
| `EXPLAIN ESTIMATE SELECT ...` | 预计读取的 rows / marks / parts 数与分区 | 快速估算查询规模（无需真正读数据） |
| `EXPLAIN ANALYZE SELECT ...` | 实际运行并给出每个算子的耗时与行数 | 定位真实瓶颈（注意会真实执行查询） |
| `EXPLAIN indexes = 1 SELECT ...` | **主索引/跳数索引裁剪过程**：parts、granules、Index 条件及剩余量 | 验证排序键与跳数索引是否生效（本节重点） |

### 6.3 主索引与分区裁剪：用 `EXPLAIN indexes = 1` 验证

```sql
EXPLAIN indexes = 1
SELECT count()
FROM lakehouse.events_local
WHERE event_type = 'purchase'
  AND ts >= toDateTime64('2026-01-01 00:00:00', 3, 'UTC')
  AND ts <  toDateTime64('2026-02-01 00:00:00', 3, 'UTC');
```

输出结构示意（不同版本措辞略有差异，重点是看 `ReadFromMergeTree` 子树）：

```text
Expression ((Projection + Before ORDER BY))
  Aggregating
    Expression (Before GROUP BY)
      ReadFromMergeTree (lakehouse.events_local)
      Indexes:
        MinMax
          Keys: ts
          Condition: ...
          Parts: 3/12                       ← 分区/part 级裁剪：12 个 part 只读 3 个
          Granules: 120/4800                ← 索引级裁剪：只读 120 个 granule
        Partition
          Keys: toYYYYMM(ts)
          Condition: ...
          Parts: 3/12
        PrimaryKey
          Keys: event_type, ts
          Condition: (event_type in ['purchase', 'purchase']) AND (ts >= ... AND ts < ...)
          Granules: 120/4800
```

**如何读**：

- `Parts: x/y`：分区裁剪（`Partition` 段）与 part 的 minmax 组合后剩余要读的 part 数；不按分区过滤时（例如查询跨越很多月）这里会接近全量。
- `Granules: a/b`：主索引二分后剩余 granule 数；`a/b` 越小说明排序键越有效。若 `a/b ≈ 1`，说明条件基本没裁剪任何数据（排序键没用上或是低选择性值）。
- 与上表对照：`WHERE ts >= ...`（不带 `event_type`）时 `PrimaryKey` 段会显示无法裁剪或只按 `ts` 部分裁剪（若 `ts` 不在前缀甚至完全不出现），只有 `Partition` 段按月裁剪。

**分区裁剪**的写法要求：谓词可直接匹配分区表达式（`toYYYYMM(ts)` 对应 `ts` 的范围/等值比较），优化器会自动推导；`toYYYYMM(ts) = 202601` 也可，但更推荐对 `ts` 写范围（可同时利用排序键与分区，且避免对列套函数）。

### 6.4 PREWHERE：先读过滤列，再读其他列

- `PREWHERE` 让 ClickHouse 先只读过滤条件用到的列（通常是排序列/低基数小列），把不满足条件的行筛掉后再读其它列（如昂贵的 `payload`）。对于宽表/大字段尤其有效。
- 现代 ClickHouse 默认会自动把合适的 `WHERE` 条件提升为 `PREWHERE`（由 `optimize_move_to_prewhere=1` 控制），大多数情况下**不需要手写**；当自动选择不理想时可显式指定。
- 典型例子：`SELECT payload FROM lakehouse.events FINAL WHERE event_type='page_view' AND ts >= ...` 中，`event_type`、`ts` 先被读出并过滤，仅命中 granule 的行才去读 `payload` 列。注意 granule 级读取无法跳过 granule 内部的 payload 行，但能跳过整个不命中的 granule 的 payload 文件偏移，减少 I/O。

```sql
SELECT count()
FROM lakehouse.events FINAL
PREWHERE event_type = 'purchase'
WHERE JSONExtractString(payload, 'country') = 'CN';
```

### 6.5 跳数索引与模糊匹配的取舍

- `minmax`：适合数值/时间范围，granule 内 min/max 与查询范围不相交则整块跳过。
- `set(N)`：每 granule 存最多 N 个去重值，适合低基数字符串等值（`source IN (...)`）。
- `bloom_filter`：每 granule 布隆过滤器，适合高基数等值（`event_id = ?`、`order_id = ?`）。
- `tokenbf_v1`/`ngrambf_v1`：文本分词/ngram，适合 `LIKE '%keyword%'`、`hasToken`。
- 代价：每个索引都会在写入/合并时计算并存储；太多索引会拖慢 merge、放大写入。一般只对「排序键无法覆盖且高频过滤」的 1–3 个列建索引。

### 6.6 FINAL 的代价与优化路径

`FINAL` 对 `ReplacingMergeTree` 的含义：在同一分区的所有活跃 part 上，按排序键做归并，对每个键按版本列保留最新行。代价模型：

| 因素 | 对 FINAL 成本的影响 | 缓解手段 |
| --- | --- | --- |
| 单分区 part 数 | part 越多归并越重（可能触发流式归并） | 合理批量写入让 merge 跟上；避免频繁小批 |
| 分区数 | 传统 FINAL 会跨分区归并；分区可并行独立处理 | `do_not_merge_across_partitions_select_final=1`（前提见 3.8） |
| 过滤条件 | 能先按分区/主键过滤则只对剩余 part 做归并 | 把 `event_type`/`ts` 范围写进 WHERE，避免全表 FINAL |
| 选择列数 | 读取列越多 I/O 越大 | 只选必要列；聚合先在最内层做 `count()`/`sum()` 也可减少列读取 |
| 重复行数量 | 重复多则归并输出小，但比较多 | 上游尽量去重、幂等写入 |

替代 FINAL 的方案对比：

| 方案 | 精确性 | 成本 | 适用 |
| --- | --- | --- | --- |
| `SELECT ... FINAL` | 精确（当前所有已写入版本） | 中–高（归并） | 明细点查、小范围报表、验证数据 |
| `argMax(col, ingested_at) GROUP BY key` | 精确 | 聚合，减少输出 | 按 `event_id`/`order_id` 取最新状态的报表 |
| MV + `-State/-Merge` | 取决于状态设计（如 `uniq` 精确去重） | 写入时预计算，查询极快 | 高频看板（见第 7 章） |
| `OPTIMIZE ... FINAL` 后普通查询 | 精确直到下次写入 | 重写整个分区，生产慎用 | 维护窗口一次性整理 |
| 接受近似（不加 FINAL） | 最终一致，短期可能重复 | 最低 | 容忍重复的内部监控、进一步用 `uniq` 抵消重复 |

### 6.7 JOIN 策略与字典

ClickHouse 的 JOIN 默认把**右表**加载到内存构建哈希表（`hash`/`parallel_hash`），左表流式探测。因此写 JOIN 的口诀是：**小表在右，大表在左**。

| 算法（`join_algorithm`） | 原理 | 适用 |
| --- | --- | --- |
| `hash`（默认） | 右表构建哈希表 | 右表能放进内存（最常见） |
| `parallel_hash` | 并行构建哈希表（多线程） | 右表较大、多核 |
| `partial_merge` | 两表按 JOIN 键排序后归并，可溢写磁盘 | 右表内存放不下；`join_algorithm='partial_merge'` 或自动回退 |
| `full_sorting_merge` | 两表全排序归并 | 大表大表、已有排序可利用 |
| `direct` / `auto` | 直接字典查找 / 自动选择 | 配合字典与 `join_algorithm='auto'`（较新版本默认） |

JOIN 最佳实践：

```sql
-- 1) 小表在右，先过滤再 JOIN
SELECT e.country, sum(e.amount) AS gmv
FROM training.orders_local AS e FINAL
JOIN (SELECT country_code FROM (SELECT 'CN' AS country_code UNION ALL SELECT 'US')) AS c
  ON e.country = c.country_code
GROUP BY e.country;

-- 2) 字典：适合「维度表小、高频 lookup」场景，常驻内存、无需 JOIN
--    DDL 示例（生产可由 config.xml 的 dictionaries 或 SQL 创建）：
CREATE DICTIONARY IF NOT EXISTS training.country_dim
(
    code String,
    name String
)
PRIMARY KEY code
SOURCE(CLICKHOUSE(host 'localhost' port 9000 user 'lakehouse' password '' db 'training' table 'country_dim_src'))
LIFETIME(MIN 600 MAX 1200)
LAYOUT(FLAT());
-- 查询时直接 dictGet，比 JOIN 更轻
SELECT dictGet('training.country_dim', 'name', toUInt64(1));
```

> 注：上例字典源表示意，生产应使用带密码的配置或 `SOURCE(CLICKHOUSE(...))` 指向实际维表；本仓库当前未使用字典。大表 JOIN 大表应尽量避免；能预聚合进 MV 或转换成宽表更好。

### 6.8 分布式查询：协调、下推与失败处理

- 查询 `lakehouse.events`（Distributed）时，收到的节点做协调：把查询按 shard 拆分，发往每个 shard 的一个副本；每个 shard 先本地过滤/预聚合（**下推**），协调节点再合并。
- 减少跨节点传输的写法：聚合尽量在子查询内完成、避免 `SELECT *`、GROUP BY 键使用低基数、`LIMIT` 尽量配合 `ORDER BY` 产生 top-N 下推（`optimize_distributed_group_by_sharding_key` 等优化在适用时生效）。
- 关键设置：

| 设置 | 作用 |
| --- | --- |
| `optimize_skip_unused_shards` | 当 WHERE 能对分片键做裁剪时跳过不相关 shard（对 `rand()` 分片基本无效；按 `cityHash64(event_id)` 分片时有用） |
| `skip_unavailable_shards` | 有 shard 不可用时跳过而不是整个查询失败（默认 `0`，生产查询容错可设为 1，`clusterAllReplicas` 场景推荐） |
| `max_parallel_replicas` / parallel replicas 设置 | 并行副本查询，见 10.6 |
| `load_balancing` | 同 shard 选副本策略：`random`（默认）、`nearest_hostname`、`in_order`、`first_or_random` |
| `prefer_localhost_replica` | 优先本地副本（减少网络跳数），默认开启 |
| `distributed_product_mode` | 分布式 JOIN 时如何协调（默认 `deny` 限制跨 shard 分布式 JOIN，需显式开启） |

- 观测：`system.query_log` 中分布式查询会有 `is_initial_query` 与 `initial_query_id` 关系；各节点的 `ProfileEvents` 可用 `clusterAllReplicas('lakehouse', system.query_log)` 汇总查看。

### 6.9 窗口函数、漏斗与留存

```sql
-- 窗口函数：每个用户按时间排序的事件序列，计算相邻事件间隔与排名
SELECT
    user_id,
    ts,
    event_type,
    row_number() OVER (PARTITION BY user_id ORDER BY ts) AS rn,
    lagInFrame(ts) OVER (PARTITION BY user_id ORDER BY ts) AS prev_ts,
    dateDiff('second', prev_ts, ts) AS gap_s
FROM (
    SELECT JSONExtractString(payload, 'user_id') AS user_id, ts, event_type
    FROM lakehouse.events FINAL
    WHERE event_type IN ('page_view', 'add_to_cart', 'purchase')
      AND ts >= now() - INTERVAL 1 DAY
)
ORDER BY user_id, ts
LIMIT 20;

-- 漏斗：7 天内 浏览 → 加购 → 下单 的转化（windowFunnel 返回满足的最大步骤数）
SELECT
    level,
    count() AS users
FROM (
    SELECT
        JSONExtractString(payload, 'user_id') AS user_id,
        windowFunnel(7 * 86400)(
            ts,
            event_type = 'page_view',
            event_type = 'add_to_cart',
            event_type = 'purchase'
        ) AS level
    FROM lakehouse.events FINAL
    WHERE event_type IN ('page_view', 'add_to_cart', 'purchase')
      AND ts >= now() - INTERVAL 8 DAY
    GROUP BY user_id
)
GROUP BY level
ORDER BY level;
```

> 性能提示：`windowFunnel` 与窗口函数都需要在内存中维护每 key 的状态，对 `user_id` 全量历史计算代价高；应限制时间范围（`ts >= ...` 先过滤）并考虑按天预聚合（漏斗多用于短窗口探索，留存用按日聚合的 MV）。

```sql
-- 留存：按首次活跃日 cohort，统计后续第 N 天回访（需按用户+日聚合后再算）
SELECT
    first_day,
    day,
    countDistinctIf(user_id, day = first_day + 1) AS d1_users
FROM (
    SELECT
        user_id,
        toDate(ts) AS day,
        min(toDate(ts)) OVER (PARTITION BY user_id) AS first_day
    FROM (
        SELECT DISTINCT JSONExtractString(payload, 'user_id') AS user_id, ts
        FROM lakehouse.events FINAL
        WHERE event_type = 'page_view' AND ts >= now() - INTERVAL 14 DAY
    )
)
GROUP BY first_day, day
ORDER BY first_day, day;
```

### 6.10 聚合函数选型：uniqExact、uniqCombined、argMax、-If/-State

| 函数 | 语义 | 内存/精度 | 何时用 |
| --- | --- | --- | --- |
| `uniqExact(x)` | 精确去重计数 | 内存与基数线性；大基数可能溢出/慢 | 对账、精确报数的日终统计 |
| `uniqCombined(x)` / `uniq(x)` | 近似去重（HyperLogLog 类，误差约几个百分点内，官方给出不同基数的典型误差） | 固定小内存、快 | 看板级 UV、探索性分析（本仓库 PaaS 看板可用） |
| `argMax(val, version)` | 取 `version` 最大行的 `val` | 每分组一个值 | 取每订单/用户最新状态，替代 FINAL |
| `sumIf` / `countIf` / `avgIf` | 条件聚合 | 无额外成本 | 多指标一行 SQL 出结果 |
| `sumState` + `sumMerge` | 可合并中间状态 | MV 写入/查询 | AggregatingMergeTree 物化视图 |
| `quantile(0.95)(x)` / `quantileExact` | 分位数 | 近似/精确 | 延迟 P95/P99 看板 |
| `topK(N)(x)` | 近似 Top-N | 固定内存 | 热门商品/页面排行 |

```sql
SELECT
    uniqExact(event_id)        AS exact_events,
    uniqCombined(8)(event_id)  AS approx_events,   -- 8 为精度参数（bits）
    argMax(payload, ingested_at) AS latest_payload,
    countIf(event_type = 'purchase') AS purchases
FROM lakehouse.events
WHERE ts >= now() - INTERVAL 1 HOUR;
```

### 6.11 物化视图汇总：查询期的「降维打击」

高频看板（分钟/小时/国家/事件类型）不应每次扫明细，而是在写入时用 MV 预聚合（见 3.7 与 7.4）。一个常见模式是**两级**：MV 写 `AggregatingMergeTree` 分钟粒度状态 → 看板查询时 `-Merge` + `GROUP BY` 到小时/天。查询期需要从分钟粒度再次聚合时：

```sql
SELECT
    toStartOfHour(minute) AS hour,
    sumMerge(gmv_state)   AS gmv
FROM training.order_gmv_1m_agg
WHERE minute >= now() - INTERVAL 24 HOUR
GROUP BY hour
ORDER BY hour;
```

### 6.12 查询剖析：`system.query_log` 与 ProfileEvents

`system.query_log` 默认记录每个查询（每查询 1–2 行：`QueryStart`/`QueryFinish`/`ExceptionWhileProcessing`），是优化与审计的核心：

```sql
-- 最近 1 小时最慢的查询（按峰值内存 / 读取行数 / 耗时）
SELECT
    event_time,
    type,
    query_duration_ms,
    formatReadableSize(memory_usage) AS peak_mem,
    read_rows,
    formatReadableQuantity(read_rows) AS read_rows_h,
    formatReadableSize(read_bytes) AS read_bytes,
    result_rows,
    substring(query, 1, 160) AS query
FROM system.query_log
WHERE event_time > now() - INTERVAL 1 HOUR
  AND type != 'QueryStart'
  AND is_initial_query
ORDER BY query_duration_ms DESC
LIMIT 20;

-- 失败查询
SELECT event_time, exception_code, exception, substring(query, 1, 200) AS query
FROM system.query_log
WHERE event_time > now() - INTERVAL 1 HOUR
  AND type IN ('ExceptionWhileProcessing', 'ExceptionBeforeStart')
ORDER BY event_time DESC
LIMIT 20;

-- 某类查询每次扫描了多少 granule / 是否用到主索引（结合 ProfileEvents）
SELECT
    query_duration_ms,
    ProfileEvents['SelectedMarks']  AS selected_marks,
    ProfileEvents['SelectedParts']  AS selected_parts,
    ProfileEvents['SelectedColumns'] AS selected_columns,
    ProfileEvents['OSReadBytes']    AS os_read_bytes,
    ProfileEvents['RealTimeMicroseconds'] AS real_time_us,
    query
FROM system.query_log
WHERE type = 'QueryFinish' AND event_time > now() - INTERVAL 1 DAY
  AND query LIKE '%events_local%'
ORDER BY query_duration_ms DESC
LIMIT 10;
```

- 其他工具：`system.query_thread_log`（每线程耗时与 ProfileEvents）、`system.processors_profile_log`（每个算子的处理行数，需要开启 `log_processors_profiles=1`）、`system.trace_log`（采样堆栈，调试 CPU 热点）、`EXPLAIN ANALYZE`（单查询真实算子耗时）。
- 日志表本身受 TTL/大小限制，且默认在每节点本地；跨节点用 `clusterAllReplicas('lakehouse', system.query_log)`。生产可把 `log_queries` 等系统日志表配置到 `system` 库并设 TTL（`config.xml` 的 `<query_log>` 段，本仓库未自定义，使用默认保留策略）。
- 客户端调试：`clickhouse-client --print-profile-events --query "..."` 或会话级 `SET send_logs_level='trace'`（仅对当前查询打印执行日志，不要在高并发生产长期开启）。

### 6.13 内存、并发与配额

| 设置 | 默认/范围 | 建议与实践 |
| --- | --- | --- |
| `max_memory_usage` | 单查询默认 10 GiB（以 `system.settings` 为准） | 看板/BI 查询可限制到 1–4 GiB，防止单查询打满 Pod；超限报 `MEMORY_LIMIT_EXCEEDED` |
| `max_bytes_before_external_group_by` | 默认 0（不溢写） | 大聚合查询设为 `max_memory_usage` 的一半左右，超阈值先落盘再聚合，换内存防 OOM |
| `max_bytes_before_external_sort` | 默认 0 | 大 `ORDER BY` 同理，设为内存上限的一半 |
| `max_threads` | 默认等于 CPU 核数（容器 cgroup 感知） | 看板并发高时可降低单查询线程数（如 4）提高整体并发公平性 |
| `max_concurrent_queries`（server） | 默认 100 | Pod 级别并发上限；结合 `ClickHouseMetrics_Query` 告警水位 |
| `max_execution_time` | 默认 0（无限制） | BI/临时查询建议设置（如 60s），防止失控大查询占用资源 |
| `max_result_rows` / `result_overflow_mode` | 默认 0 / `throw` | 防止 `SELECT *` 拉爆网络与内存（可设 `break`） |
| `max_server_memory_usage_to_ram_ratio` | 本仓库 0.8 | 容器 limit 的 80% 为 server 总内存上限（含缓存、merge、所有查询） |
| `readonly` | 本仓库 reader profile 为 1 | 只读用户不能修改设置中影响写入/持久化的项；可调 2 允许改会话设置（权衡） |
| Quota（`users.d` 的 `quota>default`） | `default` 配额无限制 | 生产建议为 `reader` 配置自定义 quota（如每小时查询数/读取字节上限），见 9.2 |
| 资源组 / workload | 企业版或调度设置 | OSS 可用 `workload`/`priority` 类设置或独立 reader 副本；本仓库以账号与资源 limit 隔离 |

**估算内存的经验公式**（聚合/去重类查询）：

```text
内存 ≈ 分组键基数 × (键大小 + 聚合状态大小) + 哈希表开销（通常 ×1.5~2）
例：按 (minute, country) 聚合 1 小时：1440 × 200 × ~100B ≈ 30 MB → 轻松
例：按 event_id（去重 1 亿）做 uniqExact：1e8 × ~16B ≈ 1.6 GB + 开销 → 需评估或改 MV 预聚合
```

### 6.14 优化决策流程

```mermaid
flowchart TD
    Q["慢查询 / 高资源查询"] --> A{"EXPLAIN indexes=1：<br/>是否只读少量 Parts/Granules？"}
    A -->|"否：全表/整分区扫描"| B{"WHERE 是否命中排序键最左前缀？"}
    B -->|"否"| C["改写谓词：补等值维度、<br/>把函数从列上拿掉、加时间范围"]
    B -->|"是但仍读很多"| D["检查分区裁剪：<br/>是否跨太多月分区 / 分区粒度过细"]
    C --> A
    D --> E["考虑 MV 预聚合 / projection / 跳数索引"]
    A -->|"是，但耗时高"| F{"读的行多还是算得慢？<br/>看 query_log 的 read_rows 与 duration"}
    F -->|"读的行多（FINAL/重复扫描）"| G["减少 FINAL：argMax / MV /<br/>do_not_merge_across_partitions_select_final /<br/>减少 part 数"]
    F -->|"算得慢"| H["检查 JOIN 方向与算法、<br/>uniqExact→uniqCombined、窗口范围、<br/>线程数与外部聚合溢写"]
    E --> A
    G --> I["回归验证：query_log 前后对比<br/>与 EXPLAIN ANALYZE"]
    H --> I
    I --> J["固化到 SQL 模板 / MV / 告警阈值"]
```

### Lab 6：主索引、分区裁剪、PREWHERE 与 query_log

```bash
# 1) 准备一张数据量适中的表（10 万行，跨 3 个月）
ch --multiquery --query "
CREATE TABLE IF NOT EXISTS training.events_perf ON CLUSTER lakehouse
(
  event_id String,
  event_type LowCardinality(String),
  ts DateTime64(3,'UTC'),
  source LowCardinality(String),
  payload String
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (event_type, ts, event_id)
SETTINGS index_granularity = 8192;"

ch --query "INSERT INTO training.events_perf
  SELECT concat('e-', toString(number)),
         arrayElement(['page_view','add_to_cart','purchase'], (number % 3) + 1),
         toDateTime64('2026-01-01 00:00:00', 3, 'UTC') + (number % 90) * 86400 + (number % 86400),
         arrayElement(['web','app','h5'], (number % 3) + 1),
         concat('{\"user_id\":\"u-', toString(number % 5000), '\",\"country\":\"CN\"}')
  FROM numbers(100000)"
ch --query "SELECT count() FROM training.events_perf"   -- 100000

# 2) EXPLAIN indexes=1：命中排序键前缀（event_type + ts 范围）
ch --query "EXPLAIN indexes = 1
  SELECT count() FROM training.events_perf
  WHERE event_type = 'purchase'
    AND ts >= toDateTime64('2026-02-01 00:00:00', 3, 'UTC')
    AND ts <  toDateTime64('2026-03-01 00:00:00', 3, 'UTC')"

# 3) 对比：只按 ts 过滤（排序键最左列缺失），观察 PrimaryKey 段无法裁剪
ch --query "EXPLAIN indexes = 1
  SELECT count() FROM training.events_perf
  WHERE ts >= toDateTime64('2026-02-01 00:00:00', 3, 'UTC')
    AND ts <  toDateTime64('2026-03-01 00:00:00', 3, 'UTC')"

# 4) 对比：不带任何过滤（全分区/全表）
ch --query "EXPLAIN indexes = 1 SELECT count() FROM training.events_perf"

# 5) 给 source 建 set 跳数索引并观察效果
ch --query "ALTER TABLE training.events_perf ADD INDEX IF NOT EXISTS idx_source source TYPE set(8) GRANULARITY 1"
ch --query "ALTER TABLE training.events_perf MATERIALIZE INDEX idx_source"
ch --query "EXPLAIN indexes = 1 SELECT count() FROM training.events_perf WHERE source = 'web'"

# 6) 用 query_log 查看刚刚的查询耗时与读取量（先 FLUSH LOGS 让日志可见）
ch --query "SYSTEM FLUSH LOGS"
ch --query "SELECT event_time, query_duration_ms, read_rows, read_bytes,
                   ProfileEvents['SelectedMarks'] AS marks, substring(query,1,80) AS q
            FROM system.query_log
            WHERE type = 'QueryFinish' AND query LIKE '%events_perf%'
              AND event_time > now() - INTERVAL 10 MINUTE
            ORDER BY event_time DESC LIMIT 10 FORMAT Vertical"
```

**预期观察**：

- 第 2 步：`Partition`/`MinMax` 段显示只读 2 月这 1 个分区的 part（跳过了 1 月、3 月），`PrimaryKey` 段显示 `event_type` + `ts` 条件并将 granules 显著裁剪；
- 第 3 步：只按 `ts` 时 `Partition` 仍能裁剪到 2 月，但 `PrimaryKey` 段无法用 `event_type` 前缀裁剪（granule 剩余比例明显更高）；
- 第 5 步：`source` 的 `set` 索引出现 `Indexes` 下的 `Set` 条目并跳过部分 granules；
- `query_log` 中可看到耗时、读取行数与 `SelectedMarks`（标记数）的差异。

### 本篇官方参考

- EXPLAIN：[EXPLAIN Statement](https://clickhouse.com/docs/sql-reference/statements/explain)
- 稀疏主索引：[Sparse primary indexes](https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes)
- 查询优化与设置：[Session Settings](https://clickhouse.com/docs/operations/settings/settings)、[Query Complexity](https://clickhouse.com/docs/operations/settings/query-complexity)
- 聚合函数：[uniqCombined](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqcombined)、[uniqExact](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqexact)、[argMax](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/argmax)、[Parametric / windowFunnel](https://clickhouse.com/docs/sql-reference/aggregate-functions/parametric-functions)
- 窗口函数：[Window Functions](https://clickhouse.com/docs/sql-reference/window-functions)
- JOIN 与字典：[JOIN 引擎与算法](https://clickhouse.com/docs/sql-reference/statements/select/join)、[Dictionaries](https://clickhouse.com/docs/sql-reference/dictionaries)
- 分布式执行与系统表：[clusterAllReplicas](https://clickhouse.com/docs/sql-reference/table-functions/cluster)、[query_log](https://clickhouse.com/docs/operations/system-tables/query_log)
- 实践博客：[Debugging issues with system tables](https://clickhouse.com/blog/clickhouse-debugging-issues-with-system-tables)

### 本章自测

<details>
<summary>1. `EXPLAIN indexes = 1` 中 `Parts: 3/12` 和 `Granules: 120/4800` 分别代表什么？</summary>

`Parts: 3/12` 表示分区/part 级裁剪后 12 个 part 中只有 3 个需要读取（通常是分区裁剪 + minmax 年龄）；`Granules: 120/4800` 表示主索引裁剪后只读 4800 个 granule 中的 120 个。两者比值越小，说明过滤越有效。
</details>

<details>
<summary>2. 什么情况下 WHERE 条件无法利用主索引？</summary>

缺少排序键最左前缀（如 `ORDER BY (event_type, ts, event_id)` 却只过滤 `ts`）；对排序键列套了函数（`toDate(ts)`、`toString(ts)`）；使用了无法裁剪的 `LIKE '%x%'` 等表达式。改写为原始列的范围比较或调整排序键/跳数索引。
</details>

<details>
<summary>3. PREWHERE 的收益从哪来？何时不需要手写？</summary>

先只读取过滤列筛掉 granule/行，再读其他昂贵列（如 payload），减少 I/O 与解压量。现代版本会自动把合适的 WHERE 条件移动到 PREWHERE（`optimize_move_to_prewhere=1`），所以通常不需要手写；复杂表达式或自动选择不佳时可显式指定。
</details>

<details>
<summary>4. 一个高频看板的查询 `SELECT country, sum(amount) FROM orders WHERE ... GROUP BY country` 很慢，有哪几条改进路径？</summary>

① 先确认能否用分区/排序键裁剪；② 把 `country`、`amount` 独立成列并设计排序键（`country, time`）；③ 建 AggregatingMergeTree MV 预聚合；④ 若明细必须保留用于探索，明细表与 MV 并存；⑤ 用 `EXPLAIN ANALYZE` 与 `query_log` 验证优化前后 `read_rows`/耗时。
</details>

<details>
<summary>5. `uniqExact` 与 `uniqCombined` 怎么选？</summary>

`uniqExact` 精确但内存随基数线性增长，适合对账、小基数或日终精确统计；`uniqCombined`（或 `uniq`）用固定较小内存给出近似值，适合 UV 看板、探索性分析、高基数大窗口。看板对可接受误差提前与业务确认。
</details>

<details>
<summary>6. 大聚合查询经常 OOM，应该调什么？</summary>

降低单查询 `max_memory_usage`（或让用户遵守配额）；设置 `max_bytes_before_external_group_by` 与 `max_bytes_before_external_sort` 允许溢写磁盘（约为内存上限一半）；减小扫描范围/改用 MV 预聚合；增加 Pod 内存 limit 或 shard 数；查看 `query_log.memory_usage` 找最耗内存的查询。
</details>

---

## 第 7 章 实时分析生产案例：订单 / GMV 看板

> 本章把前六章串成一个完整生产场景：上游 `order_*` 事件经 Pub/Sub → Dataflow 写入 `lakehouse.events`，在 ClickHouse 内通过物化视图派生订单状态表与分钟级预聚合，支撑「分钟 GMV / 国家 GMV / Top-N / 漏斗 / 新鲜度」看板。所有 SQL 均只依赖本仓库已有的 `lakehouse.events`（列：`event_id, event_type, ts, source, payload, ingested_at`）。

### 7.1 需求与事件契约

**业务事件**（沿用仓库数据契约：`event_id`、`event_type`、`ts`、`source`、`payload`）：

| event_type | payload 示例 | 语义 |
| --- | --- | --- |
| `page_view` | `{"user_id":"u-1","url":"/sku/sku-9","country":"CN"}` | 浏览 |
| `add_to_cart` | `{"user_id":"u-1","sku":"sku-9","country":"CN"}` | 加购 |
| `order_created` | `{"order_id":"o-1001","user_id":"u-42","amount":"128.50","currency":"CNY","country":"CN","sku":"sku-9","status":"created"}` | 下单 |
| `order_paid` | `{"order_id":"o-1001","user_id":"u-42","amount":"128.50","currency":"CNY","country":"CN","sku":"sku-9","status":"paid"}` | 支付成功（GMV 计入点） |
| `order_refunded` | `{"order_id":"o-1001","user_id":"u-42","amount":"128.50","currency":"CNY","country":"CN","sku":"sku-9","status":"refunded"}` | 退款 |

**看板指标定义（先定义再写 SQL，避免口径争议）**：

| 指标 | 口径 | 查询对象 |
| --- | --- | --- |
| GMV（分钟/国家） | 按 `order_paid` 事件发生时间（`ts`）归分钟，按 `country` 分组，`amount` 求和；同一 `order_id` 去重 | 明细 `FINAL` 或预聚合 MV |
| 支付订单数 | 同一分钟/国家的 `uniqExact(order_id)` | 同上 |
| 客单价 AOV | GMV / 支付订单数 | 看板计算 |
| Top-N 商品 | 按 `sku` 汇总 GMV 取前 N | 分钟聚合或明细 |
| 下单→支付转化漏斗 | `add_to_cart → order_created → order_paid`（7 天窗口） | `windowFunnel` |
| 数据新鲜度 | `now64(3) - max(ingested_at)`（摄入延迟）与 `now64(3) - max(ts)`（事件延迟） | `lakehouse.events` |
| 重复率 | 最近 N 分钟 `count() - uniqExact(event_id)` / `count()` | 不带 `FINAL` 的 `events` |

> 金额字段在 JSON 中以字符串保存（`"128.50"`），提取时用 `toDecimal64OrZero(JSONExtractString(payload,'amount'), 2)` 避免浮点误差；若上游直接传数字，`toDecimal64OrZero(toString(JSONExtract(payload,'amount','Float64')), 2)` 也可但会引入浮点舍入。

### 7.2 端到端实时链路

```mermaid
flowchart LR
    U["业务系统"] -->|"发布 JSON 事件"| PS["Pub/Sub<br/>events-raw"]
    PS -->|"subscription events-stream"| DF["Dataflow<br/>解析 / 4s 窗口 + 2s 缓冲 / 5000 行批"]
    DF -->|"insert_distributed_sync=1"| EV["lakehouse.events<br/>Distributed(rand())"]
    EV --> EL["lakehouse.events_local<br/>ReplicatedReplacingMergeTree<br/>(event_type, ts, event_id)"]
    EL -->|"MV orders_state_mv<br/>仅 order_* 事件"| OL["training.orders_local<br/>ReplicatedReplacingMergeTree<br/>ORDER BY (order_id, updated_at)"]
    OL -->|"MV order_state_1m_mv<br/>argMaxState 按分钟/国家/订单"| AGG["training.order_state_1m_agg<br/>AggregatingMergeTree"]
    EL -->|"直接查询（探索/对账）"| BI1["BI / 临时分析<br/>FINAL + JSONExtract"]
    OL -->|"FINAL / argMax 精确查询"| BI2["精确报表（低并发）"]
    AGG -->|"argMaxMerge + sum<br/>毫秒级"| BI3["实时 GMV 看板（高并发）"]
    DF -.->|"失败解析"| DLQ["GCS deadletter"]
```

**关键架构规则（避免踩坑）**：物化视图必须建在**本地表**（`events_local` / `orders_local`）上，而不是 `Distributed` 表上。原因：写入 `events`（Distributed）会被路由到各 shard 的 `events_local`，只有本地表上的 MV 才会随写入触发；MV 的目标表也应是各 shard 的本地表（`ON CLUSTER` 在各 shard 建同名表），查询时再经 Distributed 表或 `clusterAllReplicas` 汇总。若把 MV 建在 Distributed 表上，写入经 Distributed 转发的数据**不会**触发它。

### 7.3 第一步：从事件流派生订单状态表

```sql
-- 1) 订单状态本地表（每个 shard 一份，Replicated）
CREATE TABLE IF NOT EXISTS training.orders_local ON CLUSTER lakehouse
(
    order_id    String,
    user_id     String,
    amount      Decimal(18, 2),
    currency    LowCardinality(String),
    country     LowCardinality(String),
    status      LowCardinality(String),
    sku         LowCardinality(String),
    updated_at  DateTime64(3, 'UTC'),          -- 业务事件时间 ts
    last_event_id String,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/training/orders_local', '{replica}', ingested_at)
PARTITION BY toYYYYMM(updated_at)
ORDER BY (order_id, updated_at);

-- 2) 分布式查询/入口包装（可选；看板多数直接查 MV 的分布式包装）
CREATE TABLE IF NOT EXISTS training.orders ON CLUSTER lakehouse
AS training.orders_local
ENGINE = Distributed(lakehouse, training, orders_local, cityHash64(order_id));

-- 3) 物化视图：在 events_local 上监听 order_* 事件并抽取列
CREATE MATERIALIZED VIEW IF NOT EXISTS training.orders_state_mv ON CLUSTER lakehouse
TO training.orders_local
AS
SELECT
    JSONExtractString(payload, 'order_id')                       AS order_id,
    JSONExtractString(payload, 'user_id')                        AS user_id,
    toDecimal64OrZero(JSONExtractString(payload, 'amount'), 2)   AS amount,
    JSONExtractString(payload, 'currency')                       AS currency,
    JSONExtractString(payload, 'country')                        AS country,
    JSONExtractString(payload, 'status')                         AS status,
    JSONExtractString(payload, 'sku')                            AS sku,
    ts                                                           AS updated_at,
    event_id                                                     AS last_event_id
FROM lakehouse.events_local
WHERE event_type IN ('order_created', 'order_paid', 'order_refunded');
```

设计说明：

- `WHERE event_type IN (...)` 写在 MV 中，只有订单事件才进入 `orders_local`，避免把全部事件流量写入订单表。
- 同一订单的 `order_created → order_paid → order_refunded` 产生多行，排序键 `(order_id, updated_at)` 让同订单版本相邻，`ReplacingMergeTree(ingested_at)` 在 merge 时保留最新摄入版本；重复投递的同版本事件也会被合并。
- 关联 Distributed 场景：MV 的源是 `events_local`（本地），所以每个 shard 各自把本 shard 上的订单事件写入本 shard 的 `orders_local`，`cityHash64(order_id)` 用于 `training.orders` 的查询路由（`optimize_skip_unused_shards` 可剪枝）。若需要同一订单的所有版本位于同一 shard 以做跨版本聚合，按 `order_id` 分片即可满足。
- **回填历史数据**：若 `orders_local` 是后加的，需要手工回填一次：

```sql
INSERT INTO training.orders_local
SELECT
    JSONExtractString(payload, 'order_id'),
    JSONExtractString(payload, 'user_id'),
    toDecimal64OrZero(JSONExtractString(payload, 'amount'), 2),
    JSONExtractString(payload, 'currency'),
    JSONExtractString(payload, 'country'),
    JSONExtractString(payload, 'status'),
    JSONExtractString(payload, 'sku'),
    ts,
    event_id,
    now64(3)
FROM lakehouse.events_local
WHERE event_type IN ('order_created', 'order_paid', 'order_refunded')
  AND ts >= now() - INTERVAL 90 DAY;
```

（回填后再建 `orders_state_mv`，否则回填数据也会触发 MV 造成双写。回填时的 `ingested_at` 用 `now64(3)` 或原事件的 `ingested_at` 均可，但需保证「新版本 `ingested_at` 更大」的语义。）

### 7.4 第二步：精确查询（FINAL 与 argMax 口径）

```sql
-- A) 最近 1 小时按分钟、国家的 GMV 与支付订单数（精确，依赖 FINAL）
SELECT
    toStartOfMinute(updated_at) AS minute,
    country,
    sum(amount)                 AS gmv,
    uniqExact(order_id)         AS paid_orders,
    round(gmv / nullIf(paid_orders, 0), 2) AS aov
FROM training.orders FINAL
WHERE status = 'paid'
  AND updated_at >= now() - INTERVAL 1 HOUR
GROUP BY minute, country
ORDER BY minute DESC, gmv DESC;

-- B) 等价的 argMax 写法（不依赖 FINAL；先按订单取最新状态，再汇总）
SELECT
    toStartOfMinute(paid_at) AS minute,
    country,
    sum(amount) AS gmv,
    uniqExact(order_id) AS paid_orders
FROM (
    SELECT
        order_id,
        argMax(status,     ingested_at) AS status,
        argMax(amount,     ingested_at) AS amount,
        argMax(country,    ingested_at) AS country,
        argMax(updated_at, ingested_at) AS paid_at
    FROM training.orders
    WHERE updated_at >= now() - INTERVAL 1 DAY      -- 先按业务时间粗过滤，减少参与 argMax 的行
    GROUP BY order_id
)
WHERE status = 'paid' AND paid_at >= now() - INTERVAL 1 HOUR
GROUP BY minute, country
ORDER BY minute DESC, gmv DESC;
```

> 注意 B 中 `paid_at` 取的是订单**最新状态事件**的时间；当订单后来退款时，`status` 变为 `refunded` 会被 `WHERE status='paid'` 剔除。因此两套口径的差异是：A 只看「当前状态为 paid 且最近一次状态更新时间在 1 小时内」的订单；B 同理。如果业务口径是「支付发生后永不撤销的 GMV（退款单独统计）」，应改为基于事件语义的查询/预聚合（见 7.5）。

```sql
-- C) 直接从事件流计算分钟 GMV（不经 orders_local，适合对账/探索）
SELECT
    toStartOfMinute(ts) AS minute,
    JSONExtractString(payload, 'country') AS country,
    sum(toDecimal64OrZero(JSONExtractString(payload, 'amount'), 2)) AS gmv,
    uniqExact(JSONExtractString(payload, 'order_id')) AS paid_orders
FROM lakehouse.events FINAL
WHERE event_type = 'order_paid'
  AND ts >= now() - INTERVAL 1 HOUR
GROUP BY minute, country
ORDER BY minute DESC, gmv DESC;

-- D) Top-N 商品（最近 1 小时 GMV Top 10）
SELECT
    JSONExtractString(payload, 'sku') AS sku,
    sum(toDecimal64OrZero(JSONExtractString(payload, 'amount'), 2)) AS gmv,
    uniqExact(JSONExtractString(payload, 'order_id')) AS orders
FROM lakehouse.events FINAL
WHERE event_type = 'order_paid'
  AND ts >= now() - INTERVAL 1 HOUR
GROUP BY sku
ORDER BY gmv DESC
LIMIT 10;

-- E) 漏斗：加购 → 下单 → 支付（7 天窗口，按 user_id）
SELECT level, count() AS users
FROM (
    SELECT
        JSONExtractString(payload, 'user_id') AS user_id,
        windowFunnel(7 * 86400)(
            ts,
            event_type = 'add_to_cart',
            event_type = 'order_created',
            event_type = 'order_paid'
        ) AS level
    FROM lakehouse.events FINAL
    WHERE event_type IN ('add_to_cart', 'order_created', 'order_paid')
      AND ts >= now() - INTERVAL 8 DAY
    GROUP BY user_id
)
GROUP BY level
ORDER BY level;

-- F) 数据新鲜度与重复率自检（最近 5 分钟；不带 FINAL 观察原始摄入）
SELECT
    count()                                   AS raw_rows,
    uniqExact(event_id)                       AS unique_event_ids,
    raw_rows - unique_event_ids               AS duplicate_rows,
    round(100 * duplicate_rows / nullIf(raw_rows, 0), 2) AS duplicate_pct,
    max(ingested_at)                          AS last_ingested_at,
    now64(3) - max(ingested_at)               AS ingest_lag,
    now64(3) - max(ts)                        AS event_lag,
    countIf(ingested_at - ts > INTERVAL 10 SECOND) AS late_rows
FROM lakehouse.events
WHERE ts >= now() - INTERVAL 5 MINUTE;
```

### 7.5 第三步：高并发看板——AggregatingMergeTree 预聚合

`FINAL` 明细查询在并发升高、数据量变大后会变慢；面向看板的高频查询用 MV 预聚合。下面用「**按支付分钟冻结 GMV**」的行业口径（GMV 在支付时点计入，退款作为独立负向指标/单独统计），这样同一订单的多个版本不会导致同一分钟重复累加：

```sql
-- 1) 目标表：键 = (minute, country, order_id)，同键多个版本用 argMax 状态合并保留最新摄入
CREATE TABLE IF NOT EXISTS training.order_state_1m_agg ON CLUSTER lakehouse
(
    minute       DateTime,
    country      LowCardinality(String),
    order_id     String,
    amount_state AggregateFunction(argMax, Decimal(18, 2), DateTime64(3, 'UTC')),
    status_state AggregateFunction(argMax, LowCardinality(String), DateTime64(3, 'UTC')),
    sku_state    AggregateFunction(argMax, LowCardinality(String), DateTime64(3, 'UTC')),
    user_state   AggregateFunction(argMax, String, DateTime64(3, 'UTC'))
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (minute, country, order_id);

-- 2) MV：监听 orders_local；同一 block 内先按 (minute, country, order_id) 聚合状态
CREATE MATERIALIZED VIEW IF NOT EXISTS training.order_state_1m_mv ON CLUSTER lakehouse
TO training.order_state_1m_agg
AS
SELECT
    toStartOfMinute(updated_at) AS minute,
    country,
    order_id,
    argMaxState(amount, ingested_at) AS amount_state,
    argMaxState(status, ingested_at) AS status_state,
    argMaxState(sku,    ingested_at) AS sku_state,
    argMaxState(user_id, ingested_at) AS user_state
FROM training.orders_local
GROUP BY minute, country, order_id;
```

```sql
-- 3) 看板查询：先按 (minute, country, order_id) 合并状态（同键重复版本在这里塌缩），再按分钟/国家汇总
SELECT
    minute,
    country,
    sum(amount)          AS gmv,
    uniqExact(order_id)  AS paid_orders,
    round(gmv / nullIf(paid_orders, 0), 2) AS aov
FROM (
    SELECT
        minute,
        country,
        order_id,
        argMaxMerge(amount_state) AS amount,
        argMaxMerge(status_state) AS status
    FROM training.order_state_1m_agg
    WHERE minute >= now() - INTERVAL 1 HOUR
    GROUP BY minute, country, order_id
)
WHERE status = 'paid'
GROUP BY minute, country
ORDER BY minute DESC, gmv DESC;
```

**为什么这样设计能抗重复投递**：同一条 `order_paid` 事件被重复写入时，会产生多个相同 `(minute, country, order_id)` 的记录，但它们的 `amount_state`/`status_state` 都是 `argMaxState(...)`；AggregatingMergeTree 在 merge 与查询 `argMaxMerge` 时按 `(minute, country, order_id)` 塌缩为一行，取 `ingested_at` 最大的值。不同分钟的同一订单（例如 10:01 下单、10:02 支付）分别进入不同 `minute` 行；由于只有 `order_paid` 且 `status='paid'` 的行会被 GMV 汇总，`order_created` 行的 `status='created'` 会被过滤掉，不会重复计入。退款事件（`status='refunded'`，发生在退款分钟）在另一分钟行里，不改变已计入的支付分钟 GMV——若要「净 GMV」可再按退款分钟单独汇总负值或另建退款 MV。

**对账与兜底**：日终用 7.4 的精确查询（或直接从 Iceberg silver 批处理）与 MV 结果比对；差异来源通常是迟到事件（`ts` 很晚才到达）或极少数乱序版本，可在夜间用批处理从 bronze/Iceberg 重算当天数据补正。

### 7.6 一致性与延迟权衡

```mermaid
sequenceDiagram
    autonumber
    participant Biz as 业务系统
    participant PS as Pub/Sub
    participant DF as Dataflow（4s 窗口 + 2s 缓冲）
    participant CH as ClickHouse events_local
    participant MV as orders_state_mv → orders_local
    participant AGG as order_state_1m_mv → order_state_1m_agg
    participant BI as 看板
    Biz->>PS: 发布 order_paid 事件（t=0s）
    PS->>DF: 消息可见（~100–500ms）
    DF->>DF: 事件时间/处理时间窗口 + 聚合批次（~2–6s）
    DF->>CH: INSERT events（insert_distributed_sync=1，等待各 shard）
    CH->>MV: 同一 INSERT 触发本地 MV，写入 orders_local
    MV->>AGG: orders_local INSERT 再触发 MV，写入 order_state_1m_agg
    CH-->>DF: ACK（各 shard 已落盘）
    DF-->>BI: 端到端可见延迟通常 3–8s（P95 取决于窗口对齐与 merge/复制）
    BI->>AGG: 查询分钟 GMV（argMaxMerge）
    BI->>CH: 校验新鲜度（max(ingested_at)）
```

| 关注点 | 明细 `FINAL` | 预聚合 MV | 说明/建议 |
| --- | --- | --- | --- |
| 可见延迟 | 写入 ACK 后即可查（秒级） | MV 同事务式触发，基本同时可查 | 实际延迟主要在 Dataflow 窗口与 `insert_distributed_sync` 等待 |
| 查询延迟（1 小时×国家） | 随 part 数/行数增长，几十 ms 到秒级 | 通常几 ms–几十 ms（聚合行数 = 分钟×国家×订单） | 看板高并发优先 MV |
| 精确性 | 高（依赖 `FINAL`） | 高（`argMax` 状态按订单塌缩；口径见 7.5） | 日终对账兜底 |
| 对迟到事件的敏感度 | 按 `ts` 归分钟，查询窗口内自动纳入 | 取决于 `updated_at` 归分钟；迟到事件会进入对应分钟行 | 监控 `ingest_lag`/`event_lag` |
| 写入放大 | 1 次写 events_local | 再写 orders_local（+ 回填/合并） | MV 链路会放大复制与合并压力，需监控 `queue_size`/`MaxPartCountForPartition` |
| 回填成本 | 无需回填 | 新 MV 需从 `orders_local` 回填 | 回填后观察 merge 压力，分批执行（按分区） |

### Lab 7：搭建 MV 链路并查询

```bash
# 1) 建 orders_local / orders 分布式表 / orders_state_mv（复用 7.3 的 DDL；已在 Lab 3 建过 orders_local 可跳过建表）
ch --multiquery --query "
CREATE TABLE IF NOT EXISTS training.orders_local ON CLUSTER lakehouse
(
    order_id String, user_id String, amount Decimal(18,2),
    currency LowCardinality(String), country LowCardinality(String),
    status LowCardinality(String), sku LowCardinality(String),
    updated_at DateTime64(3,'UTC'), last_event_id String,
    ingested_at DateTime64(3,'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/training/orders_local','{replica}', ingested_at)
PARTITION BY toYYYYMM(updated_at)
ORDER BY (order_id, updated_at);
CREATE MATERIALIZED VIEW IF NOT EXISTS training.orders_state_mv ON CLUSTER lakehouse
TO training.orders_local
AS
SELECT JSONExtractString(payload,'order_id') AS order_id,
       JSONExtractString(payload,'user_id') AS user_id,
       toDecimal64OrZero(JSONExtractString(payload,'amount'),2) AS amount,
       JSONExtractString(payload,'currency') AS currency,
       JSONExtractString(payload,'country') AS country,
       JSONExtractString(payload,'status') AS status,
       JSONExtractString(payload,'sku') AS sku,
       ts AS updated_at, event_id AS last_event_id
FROM lakehouse.events_local
WHERE event_type IN ('order_created','order_paid','order_refunded');"

# 2) 通过分布式表写入 3 条订单事件（走 events 分布式表 → events_local → MV 自动落到 orders_local）
ch --multiquery --query "
INSERT INTO lakehouse.events (event_id,event_type,ts,source,payload) VALUES
 ('ord-1','order_created', now64(3), 'test', '{\"order_id\":\"o-2001\",\"user_id\":\"u-1\",\"amount\":\"128.50\",\"currency\":\"CNY\",\"country\":\"CN\",\"status\":\"created\",\"sku\":\"sku-9\"}'),
 ('ord-2','order_paid',    now64(3), 'test', '{\"order_id\":\"o-2001\",\"user_id\":\"u-1\",\"amount\":\"128.50\",\"currency\":\"CNY\",\"country\":\"CN\",\"status\":\"paid\",\"sku\":\"sku-9\"}'),
 ('ord-3','order_paid',    now64(3), 'test', '{\"order_id\":\"o-2002\",\"user_id\":\"u-2\",\"amount\":\"59.90\",\"currency\":\"USD\",\"country\":\"US\",\"status\":\"paid\",\"sku\":\"sku-2\"}');"

# 3) 查看 orders_local 与分布式 orders 的 FINAL 结果
ch --query "SELECT order_id, status, amount, country FROM training.orders_local FINAL ORDER BY order_id, updated_at"
ch --query "SELECT order_id, status, amount FROM training.orders FINAL ORDER BY order_id, updated_at"

# 4) 建 7.5 的预聚合表与 MV，再插入一条重复的 order_paid 事件（同一 event_id 再发一次）
#    （DDL 见 7.5；这里用 ch --multiquery 执行后继续）
ch --query "INSERT INTO lakehouse.events (event_id,event_type,ts,source,payload) VALUES
 ('ord-2','order_paid', now64(3), 'test', '{\"order_id\":\"o-2001\",\"user_id\":\"u-1\",\"amount\":\"128.50\",\"currency\":\"CNY\",\"country\":\"CN\",\"status\":\"paid\",\"sku\":\"sku-9\"}')"

# 5) 查询预聚合看板 SQL（7.5 第 3 段），观察 GMV 不因重复事件翻倍
ch --query "SELECT minute, country, sum(amount) AS gmv, uniqExact(order_id) AS paid_orders
FROM (
  SELECT minute, country, order_id,
         argMaxMerge(amount_state) AS amount,
         argMaxMerge(status_state) AS status
  FROM training.order_state_1m_agg
  GROUP BY minute, country, order_id
)
WHERE status='paid'
GROUP BY minute, country
ORDER BY minute DESC"
```

**预期观察**：写入 `events` 后 `training.orders_local FINAL` 立即出现订单数据（证明 MV 建在 `events_local` 上生效）；重复发送 `ord-2` 后明细 `FINAL` 中 `o-2001` 仍为 1 行，预聚合看板的 `gmv` 为 `128.50` 而不会变成 `257.00`；`paid_orders` 为 `1`（CN）与 `1`（US）。可再查 `system.parts` 观察 `orders_local`/`order_state_1m_agg` 的 part。

### 本篇官方参考

- 物化视图：[CREATE VIEW（Materialized View）](https://clickhouse.com/docs/sql-reference/statements/create/view)
- AggregateFunction 状态与 `-Merge`：[AggregatingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree)、[AggregateFunction](https://clickhouse.com/docs/sql-reference/data-types/aggregatefunction)
- JSON 提取函数：[JSON Functions](https://clickhouse.com/docs/sql-reference/functions/json-functions)
- 漏斗与窗口函数：[windowFunnel](https://clickhouse.com/docs/sql-reference/aggregate-functions/parametric-functions)、[Window Functions](https://clickhouse.com/docs/sql-reference/window-functions)
- argMax / 去重：[argMax](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/argmax)、[Working with ReplacingMergeTree](https://clickhouse.com/docs/guides/replacing-merge-tree)

### 本章自测

<details>
<summary>1. 为什么 `orders_state_mv` 必须建在 `events_local` 而不是 `events` 上？</summary>

MV 是写入触发器，只监听直接写入其源表的 INSERT。写入 `lakehouse.events`（Distributed）时，数据被转发到各 shard 的 `events_local` 才真正落盘；建在 `events_local` 上的 MV 才会在每个 shard 上被触发，并把结果写入同 shard 的本地表。
</details>

<details>
<summary>2. 看板 GMV 用预聚合 MV 时，重复投递的事件为什么不会让 GMV 翻倍？</summary>

目标表按 `(minute, country, order_id)` 建键，金额和状态以 `argMaxState(..., ingested_at)` 存储。重复事件落入相同键，AggregatingMergeTree 与查询期 `argMaxMerge` 把同键多个状态合并为「摄入时间最大」的一个值，再按分钟/国家求和，因此不会重复累加。
</details>

<details>
<summary>3. 如果业务要求「退款要冲减 GMV（净 GMV）」，7.5 的设计缺什么？如何补？</summary>

7.5 的 GMV 在支付分钟冻结，退款事件进入退款分钟的另一行且 `status='refunded'` 被过滤，不会冲减历史支付分钟。补充方案：单独建退款 MV（按退款分钟、国家汇总 `sumIf(amount, status='refunded')` 或单独过滤 `order_refunded`），看板展示「GMV、退款额、净 GMV = GMV − 退款」；若要求按原始支付分钟冲减，则需按 `order_id` 关联原支付分钟，属于状态表 + JOIN/字典查询，复杂度与成本更高，应与业务确认口径。
</details>

<details>
<summary>4. 看板显示「新鲜度」应该监控哪两个延迟？分别意味着什么？</summary>

`ingest_lag = now64(3) - max(ingested_at)`：数据最近一次成功写入 ClickHouse 距现在多久，反映写入链路（Dataflow/ClickHouse）是否健康；`event_lag = now64(3) - max(ts)`：最新事件业务时间距现在多久，还叠加了上游事件产生延迟与迟到情况。两者持续增大分别指向管道问题或上游问题。
</details>

---

## 第 8 章 运维：复制健康、合并、变更、备份、升级与告警

> 本章与仓库的 [`docs/operations.md`](../../operations.md) 对齐，并在其基础上补充原理、SQL 细节与演练方法。所有巡检 SQL 建议用 `reader` 账号执行，避免在巡检过程中误写。

### 8.1 日常巡检清单

| 频率 | 检查项 | 命令 / SQL |
| --- | --- | --- |
| 每日 | Pod / PVC / Helm 状态 | `kubectl -n lakehouse get pods,pvc`、`helm status clickhouse -n lakehouse` |
| 每日 | 复制健康 | 查询 `system.replicas`（8.2） |
| 每日 | 分区 part 与磁盘 | 查询 `system.parts` 聚合（5.2）、`df -h` 于 Pod 内或 `system.disks` |
| 每日 | 慢查询与失败查询 | 查询 `system.query_log`（6.12） |
| 每日 | 写入新鲜度 | 7.4 的 F 查询 / `max(ingested_at)` |
| 每周 | 合并与 mutation 积压 | `system.merges`、`system.mutations`（8.3/8.4） |
| 按需 | Keeper 会话与仲裁 | `system.replicas.is_readonly`、Keeper 日志、`system.zookeeper` 路径检查（8.8） |

### 8.2 复制健康：`system.replicas` 与 `system.replication_queue`

```sql
-- 异常复制副本检测（返回空 = 健康；来自官方 system.replicas 文档推荐查询的适配版）
SELECT
    database, table, is_leader, is_readonly, is_session_expired,
    queue_size, inserts_in_queue, merges_in_queue, part_mutations_in_queue,
    absolute_delay, log_max_index, log_pointer,
    total_replicas, active_replicas, lost_part_count,
    last_queue_update_exception, zookeeper_exception
FROM system.replicas
WHERE is_readonly
   OR is_session_expired
   OR future_parts > 20
   OR parts_to_check > 10
   OR queue_size > 20
   OR inserts_in_queue > 10
   OR log_max_index - log_pointer > 10
   OR total_replicas < 2
   OR active_replicas < total_replicas;

-- 复制队列明细：定位卡在哪种条目
SELECT
    database, table, type, source_replica, new_part_name,
    num_tries, num_postponed, postpone_reason, last_exception,
    create_time, last_attempt_time
FROM system.replication_queue
ORDER BY num_tries DESC, create_time
LIMIT 30
FORMAT Vertical;
```

**判读指南**：

| 字段/现象 | 含义 | 处置 |
| --- | --- | --- |
| `is_readonly=1` | 副本与 Keeper 会话异常/无多数派，拒绝写入 | 检查 Keeper 仲裁与网络（8.8），恢复后自动重连 |
| `is_session_expired=1` | Keeper 会话过期 | 同 Keeper 排查；若 Keeper 正常看 server 日志中 zookeeper 连接错误 |
| `queue_size` 高、`inserts_in_queue` 高 | 复制条目积压，通常是源副本不可达或磁盘/网络慢 | 看 `replication_queue` 的 `last_exception`、源副本 9009 连通性、磁盘空间 |
| `absolute_delay` 持续增大 | 副本落后秒数 | 看是否某个大 part 拖慢；排查 merge 队列与磁盘 IO |
| `active_replicas < total_replicas` | 有副本失联 | 检查对应 Pod 是否 Running/Ready；重启前先确认原因 |
| `lost_part_count > 0` | 曾有 part 永久丢失记录 | 调查是否人为删 PVC 或不可恢复的损坏，必要时从 bronze 回灌 |
| `num_tries` 持续增长 | 同一复制条目反复失败 | `last_exception` 通常给出原因（checksum mismatch、no space、Keeper 错误） |

### 8.3 合并、Part 与后台活动

```sql
-- 当前正在进行的 merge
SELECT database, table, partition_id, elapsed, progress, merge_type,
       num_parts, result_part_name, formatReadableSize(total_size_bytes_compressed) AS size
FROM system.merges
ORDER BY elapsed DESC;

-- 最近 1 小时 part 事件（新增/合并/移除/损坏校验）
SELECT event_time, event_type, database, table, partition_id, part_name, rows,
       formatReadableSize(size_in_bytes) AS size, error
FROM system.part_log
WHERE event_time > now() - INTERVAL 1 HOUR
ORDER BY event_time DESC
LIMIT 50;

-- 表级存储概览（每个活跃 part 的磁盘占用与过期情况）
SELECT table, count() AS active_parts, sum(rows) AS rows,
       formatReadableSize(sum(bytes_on_disk)) AS disk,
       formatReadableSize(sum(data_compressed_bytes)) AS compressed,
       formatReadableSize(sum(data_uncompressed_bytes)) AS uncompressed,
       round(sum(data_uncompressed_bytes) / nullIf(sum(data_compressed_bytes), 0), 2) AS ratio
FROM system.parts
WHERE active AND database = 'lakehouse'
GROUP BY table;

-- 磁盘与存储策略（容量水位）
SELECT name, path, formatReadableSize(total_space) AS total,
       formatReadableSize(free_space) AS free, formatReadableSize(used_space) AS used
FROM system.disks;
```

**part 过多时的处置思路**：先看是写入批量太小（调大 Dataflow batch / 减少客户端小批），再看是否某个分区持续积累；可临时降低写入并等待 merge 追赶；检查 `system.merge_tree_settings` 中 `parts_to_delay_insert`、`parts_to_throw_insert`、`max_bytes_to_merge_at_max_space_in_pool` 等是否被改过；极端情况下（某分区）用 `OPTIMIZE TABLE ... PARTITION ... FINAL` 合并（生产低峰执行、监控 IO）。不要通过调高 `parts_to_throw_insert` 掩盖问题。

### 8.4 修改与删除数据：Mutation vs Lightweight DELETE

ClickHouse 的 `UPDATE`/`DELETE` 不是原地操作，而是**异步 mutation**：为受影响 part 生成新 part 并替换旧 part。因此：

| 操作 | 机制 | 代价 | 使用建议 |
| --- | --- | --- | --- |
| `ALTER TABLE ... UPDATE col = expr WHERE ...` | mutation：重写受影响 part 的列文件 | 高（整 part 重写） | 批量修正历史数据、一次性清洗；避免高频小范围 |
| `ALTER TABLE ... DELETE WHERE ...` | mutation：重写受影响 part 并标记删除 | 高 | 大批量按条件删除（如某测试数据）；优先 `DROP PARTITION` |
| `DELETE FROM table WHERE ...`（lightweight delete） | 写入 `_row_exists` 掩码并转换为 `ALTER ... UPDATE _row_exists = 0` 的 mutation；查询时自动追加 `PREWHERE _row_exists` | 中（宽 part 只更新掩码列并硬链接其他列） | 少量行删除；`lightweight_deletes_sync` 控制是否等待完成 |
| `ALTER TABLE ... DROP PARTITION ...` | 直接删元数据与文件 | 极低（秒级） | 整分区删除/回滚（按天/月分区时首选） |
| `TRUNCATE TABLE` | 清空整表 | 低 | 测试/重建表 |
| `ReplacingMergeTree` 插入新版本 | 只追加 | 低（正常写入） | 需要「更新语义」的常规方式（用版本列表达最新状态） |
| `OPTIMIZE ... FINAL CLEANUP`（配合 `is_deleted`） | 合并时物理清除墓碑 | 高 | 需要立即物理清理时，低峰执行 |

```sql
-- 观察 mutation 进度与历史
SELECT database, table, mutation_id, command, create_time, is_done,
       parts_to_do, parts_to_do_names, latest_failed_part, latest_fail_reason
FROM system.mutations
WHERE is_done = 0 OR create_time > now() - INTERVAL 1 HOUR
ORDER BY create_time DESC
LIMIT 20;

-- 取消一个卡住/错误的 mutation（谨慎：按需确认）
-- KILL MUTATION WHERE database='training' AND table='orders_local' AND mutation_id='mutation_3.txt';
```

**lightweight delete 示例（实验表）**：

```sql
DELETE FROM training.events_lab WHERE event_id = 'e-1000';          -- 默认等待掩码写入完成
SELECT count() FROM training.events_lab WHERE event_id = 'e-1000';   -- 0（逻辑删除已生效）
-- 物理空间要等后续 merge 清理；大量删除不要用 lightweight delete，改用 DROP PARTITION / Replacing 重灌
```

### 8.5 备份与恢复：派生层优先「回灌」，必要时 BACKUP/RESTORE

先明确本仓库的分层（[`operations.md`](../../operations.md) §3）：

| 层 | 位置 | 事实源？ | 保护 | 恢复 |
| --- | --- | --- | --- | --- |
| bronze 原始事件 | `gs://<bucket>/bronze/events/`（Parquet + Zstd） | ✅ 事实源 | GCS 版本化（仅保留 3 个非当前版本）、生命周期降冷（30d Nearline / 90d Coldline） | 从对象版本恢复 |
| Iceberg silver | `gs://<bucket>/lakehouse/` + BigLake Metastore | ✅ 事实源 | Iceberg 快照（保留 5 个 / 7 天）+ 每周维护 | 时间旅行/回滚/从 bronze 重跑 |
| ClickHouse 热数据 | `premium-rwo` PVC（每 Pod 独立） | ❌ 派生服务层（90 天 TTL） | 多副本 + PDB | 从 bronze 回灌，或新 PVC + 副本自动同步 |

**策略 1（推荐）：从 bronze 回灌，ClickHouse 不做未声明的备份**

- 理由：ClickHouse 数据完全可由 bronze 重建（Dataflow 有界读取 `gs://.../bronze/events` 写入，或 ClickHouse `s3`/`gcs` 表函数 + GCS S3 互操作 HMAC 批量导入）；副本+PVC 已覆盖节点级故障。回灌前可临时关闭 `insert_distributed_sync` 提升吞吐（[`operations.md`](../../operations.md) §3）。
- 风险控制：GCS 版本化和 Iceberg 快照是最后防线；不要对 ClickHouse 唯一副本做破坏性操作。

**策略 2：ClickHouse 原生 `BACKUP/RESTORE`（需要时再加）**

```sql
-- 语法（官方）：BACKUP DATABASE|TABLE ... TO S3('<endpoint>/<path>', '<access_key>', '<secret>') / Disk(...) / File(...)
-- 以 GCS S3 互操作端点为例（需在 GCP 创建 HMAC key，并注意密钥管理，不要写进 Git/日志）
BACKUP TABLE lakehouse.events_local
TO S3('https://storage.googleapis.com/<bucket>/clickhouse-backups/2026-01-05/events_local',
      '<HMAC_ACCESS_KEY>', '<HMAC_SECRET>')
SETTINGS compression_method = 'zstd';
-- 查看备份日志系统表
SELECT event_time, status, error, query_id FROM system.backups ORDER BY event_time DESC LIMIT 5;
-- 恢复到实验表（先建目标表结构或直接 RESTORE 到新表名）
RESTORE TABLE lakehouse.events_local AS training.events_restored
FROM S3('https://storage.googleapis.com/<bucket>/clickhouse-backups/2026-01-05/events_local',
        '<HMAC_ACCESS_KEY>', '<HMAC_SECRET>');
```

- 当前 Chart **没有**配置备份盘、S3 disk、HMAC 凭证或备份 CronJob；若启用原生备份，需要：创建 HMAC key 存 Secret Manager → 通过 env/XML 注入（勿明文进 ConfigMap）→ 调度备份任务（Kubernetes CronJob 执行 `clickhouse-client --query "BACKUP ..."`）→ 监控 `system.backups` 失败 → 定期演练 `RESTORE` 到独立表验证。也可评估社区工具（如 clickhouse-backup）但会增加自托管组件与 CVE 面，与本仓库「最小自托管面」原则冲突，需评审。
- 备份粒度：`BACKUP TABLE` 在 Replicated 表中从任一副本读取；生产建议只在一个副本上执行（`ON CLUSTER` 需注意不要重复备份到同一路径）。

```mermaid
stateDiagram-v2
    [*] --> Healthy: 多副本同步
    Healthy --> ReadOnly: Keeper 会话异常/失去多数派
    ReadOnly --> Healthy: Keeper 恢复，重建会话并追平队列
    Healthy --> Degraded: 一个副本 PVC 损坏/节点故障
    Degraded --> Healthy: 删除异常 PVC 并重启 Pod，自动从同 shard 副本拉取
    Degraded --> Rebuild: 整个 shard 丢失（罕见）
    Rebuild --> Healthy: 从 bronze 回灌（回灌期间可关闭 sync）
    Healthy --> [*]
```

### 8.6 升级与回滚

```bash
# 标准升级流程（对应 operations.md §4.2）
# 1) 修改 values.yaml 的 tag 并锁定多架构 digest
make pin-images
python scripts/check-images.py charts/clickhouse/values.yaml
REQUIRE_DIGEST=1 python scripts/check-images.py charts/clickhouse/values.yaml

# 2) 镜像通过 Artifact Analysis 扫描后升级（生产 overlay）
helm upgrade clickhouse charts/clickhouse -n lakehouse \
  -f charts/clickhouse/values-prod.yaml \
  --set serviceAccount.gcpServiceAccount=lakehouse-clickhouse@${PROJECT_ID}.iam.gserviceaccount.com \
  --wait --timeout 15m

# 3) 回滚到上一个 revision
helm history clickhouse -n lakehouse
helm rollback clickhouse -n lakehouse
kubectl -n lakehouse rollout status statefulset/clickhouse-server --timeout=10m
```

- **滚动顺序**：StatefulSet 按序号从大到小逐个替换（`server-3 → 2 → 1 → 0`），每个新 Pod Ready 后才继续；每个 shard 至少保留一个副本。生产 `terminationGracePeriodSeconds: 180`，给优雅退出留时间。
- **Keeper 升级**：Keeper StatefulSet 同样滚动；3 副本下每次替换 1 个，始终保持多数派。Keeper 与 Server 版本兼容需关注官方发布说明；生产建议先升级 Keeper 再升级 Server（并保持 Keeper 版本 ≥ 兼容最低要求）。
- **DDL / 数据格式兼容**：ClickHouse 通常向后兼容读取旧 part 格式，但新版本写入的新特性（新数据类型、新 part 格式、新复制日志条目）可能无法被旧版本读取。滚动升级期间新旧版本共存，避免在升级窗口内执行依赖新特性的 DDL；回滚前确认没有写入旧版本不认识的格式。可关注 `system.replicas.last_queue_update_exception`（新版本写入的日志条目旧版本无法解析时的典型报错）。
- **升级前检查**：`helm diff`（如安装插件）/ `helm template` 对比；备份/确认可回灌；确认 `maxUnavailable`、PDB；检查 `system.replicas` 全部健康；确认没有正在进行的重大 mutation/merge 峰值；在维护窗口执行（GKE 节点维护窗口默认 UTC 18:00）。
- **镜像供应链**：仅使用官方 `clickhouse/clickhouse-server`、`clickhouse/clickhouse-keeper`；`check-images.py` 禁止 `:latest`；建议先同步到 Artifact Registry 并 Artifact Analysis 扫描后把 `repository` 指向私有仓库与 digest；`enable_binary_authorization=true` 时只允许带证明的镜像。

### 8.7 PVC 扩容

```bash
# 1) 确认 StorageClass 支持在线扩容（GKE CSI premium-rwo 通常支持）
kubectl get storageclass premium-rwo -o yaml | grep -i allowVolumeExpansion

# 2) 直接 patch 每个 PVC（按需逐个执行；StatefulSet 的 volumeClaimTemplates 字段不可原地修改）
kubectl -n lakehouse get pvc
kubectl -n lakehouse patch pvc data-clickhouse-server-0 -p '{"spec":{"resources":{"requests":{"storage":"750Gi"}}}}'
kubectl -n lakehouse patch pvc data-clickhouse-server-1 -p '{"spec":{"resources":{"requests":{"storage":"750Gi"}}}}'
# 生产 4 个 server + 3 个 keeper 同理；Keeper PVC 扩容需求较小

# 3) 同步 values（未来新建 Pod 使用新容量）：
#    values-prod.yaml -> server.storage: 750Gi
#    注意：helm upgrade 若发现 StatefulSet volumeClaimTemplates 变化会报 immutable 错误，
#    因此更新 values 时应使用 --reuse-values 之外的方式或仅在重建 StatefulSet（--cascade=orphan）时生效；
#    实践中先 patch PVC 保证在线，再规划窗口处理 StatefulSet 模板与 values 的一致性。

# 4) 验证
kubectl -n lakehouse get pvc
ch --query "SELECT name, formatReadableSize(total_space) AS total, formatReadableSize(free_space) AS free FROM system.disks"
```

- **重要**：`volumeClaimTemplates` 在 Kubernetes 中是 StatefulSet 的不可变字段；`helm upgrade` 修改 `server.storage` 会触发 `Forbidden: updates to statefulset spec ... are forbidden`。正确的在线扩容方式是直接扩容 PVC 并同时把 values 改到相同值；若必须让 StatefulSet 模板也更新，需要 `kubectl delete statefulset clickhouse-server --cascade=orphan` 后 `helm upgrade` 重建（Pod 不会被删除，PVC 保留），操作前评估风险并演练。
- 扩容后磁盘使用率不会立即下降；ClickHouse 会自动利用新空间继续写入与合并。

### 8.8 Keeper 恢复与仲裁

```mermaid
flowchart TD
    A["Keeper 异常 / server is_readonly=1"] --> B{"3 个 Keeper Pod 中 Ready 数？"}
    B -->|"≥ 2"| C["仲裁正常：查失联节点的 Pod 日志/PVC/节点"]
    B -->|"< 2（失去多数派）"| D["写入被拒/副本只读；查询可能仍可读"]
    C --> E["重启异常 Keeper Pod：kubectl delete pod clickhouse-keeper-X"]
    E --> F["Raft 自动补齐日志/快照，等待 Ready"]
    D --> G{"能否恢复至少 1 个旧 Pod？"}
    G -->|"能（节点/网络/PVC 临时故障）"| E
    G -->|"不能（PVC 永久损坏）"| H["用健康 Keeper 的 PVC 快照/副本重建，或初始化新集群后重新注册副本"]
    H --> I["⚠️ 切勿同时删除全部 Keeper PVC：元数据/复制日志丢失将导致表无法挂载"]
    F --> J["验证 system.replicas.is_readonly=0、queue_size 回落"]
    I --> J
```

- **开发环境只有 1 个 Keeper**：Keeper Pod 重启期间 server 无法写入（可能只读），这是预期；不要在开发环境把「Keeper 重启 = 数据损坏」混为一谈。
- **生产 3 副本**：容忍 1 个 Keeper 故障。丢失 2 个 Keeper 即失去多数派，server 无法提交复制日志/DDL，写入失败或副本只读；优先恢复至少 2 个 Keeper（重启 / 修复网络 / 恢复 PVC），绝不能删除全部 Keeper 数据目录。
- **诊断**：`kubectl -n lakehouse logs clickhouse-keeper-0 --tail=200`；进入 server Pod 执行 `SELECT * FROM system.zookeeper WHERE path = '/clickhouse'` 验证会话；`system.replicas` 的 `zookeeper_exception`、`is_session_expired`；Keeper 指标也在 9363（Keeper 进程是否暴露取决于配置，本 Chart 仅 server 配置了 prometheus 段）。
- **操作顺序**：Keeper 恢复前不要重启大批 server（会话重建风暴）；每次只处理一个 Pod，等待 Ready 与队列回落再做下一个（与 [`operations.md`](../../operations.md) §7.2 一致）。

### 8.9 监控、指标与告警建议

**暴露方式**：`config.xml` 的 `<prometheus>`（9363 `/metrics`，开启 metrics/asynchronous_metrics/events/errors/histograms），生产 overlay 由 `PodMonitoring` 每 30s 抓取（超时 10s），集群开启 `managed_prometheus`。GMP 侧指标前缀为 `ClickHouse...`（如 `ClickHouseProfileEvents_FailedInsertQuery`）。

| 指标（GKE Managed Prometheus 名称示例） | 含义 | 建议告警（示例阈值） | 处置入口 |
| --- | --- | --- | --- |
| `ClickHouseProfileEvents_FailedInsertQuery` | 指定周期内失败 INSERT 次数 | rate > 0 持续 5m | 8.10 写入失败 Playbook |
| `ClickHouseProfileEvents_FailedSelectQuery` | 失败 SELECT 次数 | rate > 0 持续 5m | 看 `query_log` 的 exception |
| `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay` | 所有复制表的最大副本延迟（秒） | > 60s 持续 5m（生产 2 副本） | 8.2 / 8.8 |
| `ClickHouseAsyncMetrics_MaxPartCountForPartition` | 单分区最大活跃 part 数 | > 150 警告，> 300 严重（`parts_to_throw_insert` 默认 300） | 5.2 / 8.3 |
| `ClickHouseMetrics_Query` | 当前并发查询数 | 接近 `max_concurrent_queries`（默认 100）的 70–80% | 6.13 限流/降线程 |
| `ClickHouseAsyncMetrics_DiskUsed` / `DiskTotal`（或系统表 `system.disks`） | 磁盘使用率 | > 75% 警告，> 85% 严重 | 8.7 扩容 / TTL 检查 |
| `ClickHouseMetrics_MemoryTracking` / `AsyncMetrics_OSMemoryTotal` | 进程内存追踪与系统内存 | 接近 limit 的 80%（`max_server_memory_usage_to_ram_ratio`） | 6.13 / 调 limit |
| `ClickHouseAsyncMetrics_ReplicasMaxQueueSize` | 副本最大队列长度 | > 100 持续 5m | 8.2 |
| `ClickHouseProfileEvents_Query` / `SelectQuery` / `InsertQuery`（吞吐） | 查询/写入速率 | 看板观察趋势 | 容量规划（10.8） |
| `ClickHouseProfileEvents_QueryTimeMicroseconds`（查询耗时） | 查询/写入耗时分布 | 结合系统表观察趋势 | 定位限流与慢查询 |

> 具体指标名以实际 `/metrics` 输出为准（不同版本 ProfileEvents/AsyncMetrics 集合略有差异）；上表之外可用 `system.metrics`、`system.asynchronous_metrics`、`system.events` 在 Pod 内直接查询同名指标。告警落地可复用 `infra/monitoring.tf` 的 Cloud Monitoring 模式，对 GMP 指标建 Dashboard 与 AlertPolicy，并把通知渠道写入 `alert_notification_channel_ids`。

**日志**：

```bash
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse"' --limit=50
kubectl -n lakehouse logs clickhouse-server-0 -c clickhouse --tail=200
kubectl -n lakehouse logs clickhouse-keeper-0 --tail=100
```

### 8.10 故障 Playbook（与 operations.md §7 对齐并扩展）

**A. ClickHouse Pod 未就绪 / 写入失败**

```mermaid
flowchart TD
    A["Pod NotReady / 写入失败"] --> B["kubectl get pods / describe pod"]
    B --> C{"PVC Bound 且磁盘未满？"}
    C -->|"否"| C1["处理 PVC / 扩容（8.7）或清理"]
    C -->|"是"| D{"Keeper 多数派存活？<br/>system.replicas.is_readonly"}
    D -->|"否"| D1["按 8.8 恢复 Keeper，等待会话重建"]
    D -->|"是"| E{"日志报错类型？"}
    E -->|"认证失败/探针失败"| E1["核对 clickhouse-credentials 与 Secret 一致，重启 Pod"]
    E -->|"Too many parts"| E2["暂停/降低写入，等待 merge 或合并分区（8.3）"]
    E -->|"MEMORY_LIMIT / OOMKilled"| E3["降查询并发/内存设置或提高 limit（6.13）"]
    E -->|"其他"| E4["按日志与 part_log/query_log 定位；单 Pod 重启前确认其他副本健康"]
    C1 --> F["验证：SELECT 1 + system.replicas"]
    D1 --> F
    E1 --> F
    E2 --> F
    E3 --> F
    E4 --> F
```

**B. 副本只读（`is_readonly=1`）**：确认 Keeper（`kubectl -n lakehouse get pods | grep keeper`、日志、`SELECT * FROM system.zookeeper WHERE path='/clickhouse'`）→ 检查 server 日志 `ZooKeeper`/`Keeper` 错误 → Keeper 恢复后 server 自动重建会话；若无多数派不可恢复，评估重建集群并注册副本（数据可由其他副本/ bronze 恢复）。

**C. Dataflow 写入失败 / 订阅积压**：`gcloud dataflow jobs list --region="$REGION"`；查看 `ClickHouseWriter` 错误（`gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR'`）；确认 ILB IP 存在且 `CLICKHOUSE_HOST` 匹配；确认 `lakehouse-streaming` 对 Secret 有 `secretAccessor`；确认 `clickhouse` 证书/密码一致；处理 ClickHouse 侧瓶颈后重启/扩 worker（`make stream-deploy STREAM_MAX_WORKERS=8` 或 `stream-update`）。Pub/Sub 保留期内消息不丢。

**D. 查询慢 / 看板超时**：查 `system.query_log` 找最慢查询与 `memory_usage`；`EXPLAIN indexes=1` 验证裁剪；必要时用 MV；检查 `ClickHouseMetrics_Query` 是否排队；对临时查询限定 `max_execution_time` 与 `max_result_rows`。

**E. 磁盘接近满**：`system.disks` 与 `df -h`；检查是否有异常大表/分区、TTL 是否生效（`SELECT * FROM system.parts WHERE active AND table='...' ORDER BY min_time`）；`DROP PARTITION`/`OPTIMIZE ... FINAL` 释放；紧急时扩容 PVC（8.7）或临时调低 TTL（与业务确认，不可逆）。

### Lab 8：运维实操——指标端点、系统表、轻量删除与备份

```bash
# 1) 验证 Prometheus 端点（通过 port-forward 访问 Pod 9363；不依赖 ILB）
kubectl -n lakehouse port-forward pod/clickhouse-server-0 9363:9363 >/tmp/ch-port-forward.log 2>&1 &
PF_PID=$!
sleep 2
curl -s http://127.0.0.1:9363/metrics | grep -E '^(ClickHouseProfileEvents_FailedInsertQuery|ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay|ClickHouseMetrics_Query)' | head -5
curl -s http://127.0.0.1:9363/metrics | wc -l
kill $PF_PID

# 2) 系统表巡检
ch --query "SELECT database, table, is_readonly, queue_size, absolute_delay, total_replicas, active_replicas FROM system.replicas"
ch --query "SELECT table, partition, count() AS parts, sum(rows) AS rows, formatReadableSize(sum(bytes_on_disk)) AS size
            FROM system.parts WHERE active AND database='training' GROUP BY table, partition ORDER BY parts DESC"
ch --query "SELECT database, table, mutation_id, command, is_done, parts_to_do FROM system.mutations ORDER BY create_time DESC LIMIT 5"

# 3) lightweight DELETE 观察（实验表）
ch --query "DELETE FROM training.events_lab WHERE event_id = 'e-1000'"
ch --query "SELECT count() FROM training.events_lab WHERE event_id = 'e-1000'"
ch --query "SELECT database, table, mutation_id, command, is_done FROM system.mutations WHERE table='events_lab' ORDER BY create_time DESC LIMIT 3"

# 4) 验证 ttl/part 合并情况（实验表可安全 OPTIMIZE）
ch --query "OPTIMIZE TABLE training.events_lab FINAL"
ch --query "SELECT name, level, rows, formatReadableSize(bytes_on_disk) AS size FROM system.parts
            WHERE active AND database='training' AND table='events_lab' ORDER BY name"

# 5) （可选）本地磁盘备份与恢复演练：BACKUP 到 default 磁盘再 RESTORE 到新表
ch --query "BACKUP TABLE training.events_lab TO Disk('default', 'backup_events_lab_$(date +%s).zip')"
ch --query "SELECT event_time, status, error FROM system.backups ORDER BY event_time DESC LIMIT 3 FORMAT Vertical"
# 记下上面查询到的备份文件名后恢复：
# ch --query "RESTORE TABLE training.events_lab AS training.events_lab_restored FROM Disk('default', '<上一步的文件名>')"
# ch --query "SELECT count() FROM training.events_lab_restored"
```

**预期观察**：`curl` 输出数十到数百个 `ClickHouse*` 指标（含 `ClickHouseMetrics_Query`、失败查询计数等）；`system.replicas` 中 dev 为 `total_replicas=1, active_replicas=1`；lightweight delete 后 `system.mutations` 出现 `ALTER TABLE training.events_lab UPDATE _row_exists = 0 WHERE event_id = 'e-1000'` 类 mutation（完成后 `is_done=1`）；备份在 `system.backups` 生成 `BACKUP_CREATED` 记录。若 Pod 无写入备份目录权限或磁盘配置不同，备份命令可能报错，记录错误信息并对照 8.5 的备份启用条件分析。

### 本篇官方参考

- 系统表总览：[System Tables](https://clickhouse.com/docs/operations/system-tables)、[replicas](https://clickhouse.com/docs/operations/system-tables/replicas)、[replication_queue](https://clickhouse.com/docs/operations/system-tables/replication_queue)、[replicas 监控建议](https://clickhouse.com/docs/operations/system-tables/overview)
- 合并与 part：[merges](https://clickhouse.com/docs/operations/system-tables/merges)、[parts](https://clickhouse.com/docs/operations/system-tables/parts)、[part_log](https://clickhouse.com/docs/operations/system-tables/part_log)、[mutations](https://clickhouse.com/docs/operations/system-tables/mutations)
- 修改与删除：[ALTER DELETE/UPDATE](https://clickhouse.com/docs/sql-reference/statements/alter/delete)、[Lightweight DELETE](https://clickhouse.com/docs/sql-reference/statements/delete)、[OPTIMIZE](https://clickhouse.com/docs/sql-reference/statements/optimize)、[DROP PARTITION](https://clickhouse.com/docs/sql-reference/statements/alter/partition)
- 备份恢复：[Backup and restore](https://clickhouse.com/docs/operations/backup)、[GCS 集成（S3 兼容/HMAC）](https://clickhouse.com/docs/integrations/gcs)
- 升级与监控：[Prometheus](https://clickhouse.com/docs/integrations/prometheus)、[system.query_log](https://clickhouse.com/docs/operations/system-tables/query_log)、[ClickHouse 排障博客：system tables](https://clickhouse.com/blog/clickhouse-debugging-issues-with-system-tables)

### 本章自测

<details>
<summary>1. `system.replicas` 中 `absolute_delay` 很高但 `is_readonly=0`，可能是什么原因？怎么排查？</summary>

副本仍可写（与 Keeper 会话正常），但落后于源副本，常见于大量复制条目排队、源副本不可达、磁盘 IO 慢或大 part 复制耗时。看 `system.replication_queue` 的 `type`/`num_tries`/`last_exception`、`queue_size`、`log_max_index - log_pointer` 以及网络/磁盘指标；不要直接重启，先确认其他副本健康与队列是否在推进。
</details>

<details>
<summary>2. 为什么大量删除应优先 `DROP PARTITION` 而不是 `ALTER TABLE DELETE` 或 lightweight DELETE？</summary>

`ALTER DELETE`/lightweight DELETE 都会生成 mutation，重写或标记受影响 part，消耗 IO 且排队串行；`DROP PARTITION` 直接删除整分区文件与元数据，秒级完成。把需要整批删除的数据设计为按时间（月/天）分区即可享受这一优势。
</details>

<details>
<summary>3. 为什么对 ClickHouse 的备份策略是「从 bronze 回灌」优先？如果要启用 `BACKUP`，还缺什么？</summary>

ClickHouse 是 90 天 TTL 的派生服务层，bronze（GCS 版本化 + Parquet）和 Iceberg 是事实源，可完整重建；多副本 + PVC 覆盖节点故障。原生 `BACKUP/RESTORE` 需要：对象存储端点与 HMAC 凭据的安全注入（Secret Manager → K8s Secret → env/配置）、备份盘或 S3 disk 配置、定时任务（CronJob）与 `system.backups` 监控、定期恢复演练。
</details>

<details>
<summary>4. 滚动升级时为什么可能看到 `last_queue_update_exception` 或新版本写入导致旧版本回滚失败？</summary>

滚动升级期间新旧版本副本共存；新版本可能写入新格式 part、新数据类型或新的复制日志条目，旧版本无法解析/读取。回滚前需确认没有不可兼容的数据写入，避免在升级窗口执行依赖新特性的 DDL。
</details>

<details>
<summary>5. 3 节点 Keeper 集群挂掉 1 个后再挂 1 个，会发生什么？</summary>

剩余 1 个节点不足多数派（quorum=2），无法提交新的复制日志与 DDL；ClickHouse 副本会因会话过期/无法写入进入只读或拒绝写入。必须恢复至少 2 个 Keeper 节点才能恢复写入。绝不删除全部 Keeper 数据目录。
</details>

---

## 第 9 章 安全：认证、授权、密钥流转、网络隔离与供应链

> 本章对应仓库的 [`docs/security.md`](../../security.md)。总体原则：**最小自托管面、最小权限、无静态密钥、默认拒绝的网络**。ClickHouse 作为唯一自托管组件，其安全边界必须逐项讲清楚，包括目前已知的缺口（VPC 内明文 ILB）。

### 9.1 两种访问控制模型：XML `users.d` vs SQL RBAC

| 维度 | XML 配置（本仓库采用） | SQL RBAC（`CREATE USER/ROLE/GRANT`） |
| --- | --- | --- |
| 存储位置 | `/etc/clickhouse-server/users.d/*.xml`，由 ConfigMap 挂载 | Keeper 中的访问实体（`access_management=1` 时启用） |
| 管理方式 | GitOps 声明式，随 Helm 升级生效；用户不能通过 SQL 改用户 | 运行时 SQL 管理，支持角色继承、行策略、配额、动态增删 |
| 密码来源 | `from_env`（容器环境变量，来自 K8s Secret） | `IDENTIFIED WITH sha256_password BY '...'` / `plaintext_password` 等；也可 `from_env` 仅限 XML |
| 能力 | 用户、profile、quota、networks 即可满足读写分离 | 细粒度 `GRANT SELECT ON db.table`、列级/行级策略、角色、`SHOW GRANTS` 审计 |
| 本仓库现状 | `lakehouse`（writer，`default` profile）+ `reader`（`readonly` profile）；两者 `access_management=0` | 未启用 SQL RBAC；`default` 用户在 XML 中定义，不能同时用 SQL 管理 |
| 适用 | 小规模、账号固定、需要声明式审计与 Git 管控 | 多租户、多角色、库表级授权、需要运行时授权变更 |

**为什么本仓库选 XML**：写入只有 Dataflow 一个 `lakehouse` 账号、读取只有 `reader`，账号模型极简；把账号与密码来源放进 GitOps Chart 便于审计与复现；密码不落盘到 Git/ConfigMap，只从 Secret 注入环境变量。**代价**：所有业务表都在 `lakehouse` 库、`reader` 拥有整个库的读权限（没有表级/行级隔离）；新增租户或细粒度授权需要改 Chart 或迁移到 SQL RBAC。

> **迁移到 SQL RBAC 的建议路径**：开启一个具备 `access_management=1` 的管理账号（或在 XML 里保留引导用户），用 SQL 创建角色与表级授权；注意**同一个访问实体不能同时由 XML 和 SQL 管理**，需逐步迁移并测试 `readonly` 与配额行为。

### 9.2 Profile、Quota、`readonly` 与行策略

- **Settings Profile**：一组会话设置（如 `readonly=1`、`max_memory_usage`、`max_execution_time`）。本仓库定义 `readonly` profile（仅 `readonly=1`），`lakehouse` 用 `default` profile。
- **`readonly` 的级别**（官方语义）：`0` = 可读写与改设置；`1` = 只读查询，不能写数据/DDL，也不能改部分设置；`2` = 只读查询，但允许改会话设置（如 `max_threads`）。本仓库 `reader` 为 `1`，最严格。
- **Quota**：限制用户在时间区间内的查询数、读取行数/字节、结果行数、执行时间等。本仓库两个账号都用 `default` quota（无限制）。生产建议给 `reader` 增加配额，防止 BI/临时查询失控拖垮写入：

```xml
<!-- 示例：在 users-lakehouse.xml 中增加 quotas 段，并让 reader 使用 reader_hourly（需配合 Chart 修改，当前仓库未配置） -->
<quotas>
  <reader_hourly>
    <interval>
      <duration>3600</duration>
      <queries>2000</queries>
      <read_rows>5000000000</read_rows>
      <result_rows>50000000</result_rows>
      <execution_time>3600</execution_time>
      <errors>1000</errors>
    </interval>
  </reader_hourly>
</quotas>
```

- **行策略（Row Policy）**：SQL RBAC 特性，可按 `currentUser()` 过滤行（如按租户）。本仓库未使用；若未来引入多租户看板，可评估 `CREATE ROW POLICY ... ON lakehouse.events FOR SELECT USING tenant_id = ...`。
- **`default` 用户锁定**：[`users-default.xml`](../../../charts/clickhouse/templates/configmap-server.yaml) 用 `replace="replace"` 清空密码并把网络限制为 `127.0.0.1/::1`，使镜像自带的空密码 `default` 用户无法从 Pod 外访问。Pod 内仍可用 `default` 本机调试（如 `clickhouse-client` 无密码查询），生产排障时注意不要依赖它，且确保 `default` 不会被重新放开网络。

### 9.3 密码与密钥流转（Secret Manager → K8s Secret → env → `from_env`）

```mermaid
flowchart LR
    subgraph GCP["GCP 项目"]
        SM1["Secret Manager<br/>lakehouse-&lt;env&gt;-clickhouse-password"]
        SM2["Secret Manager<br/>lakehouse-&lt;env&gt;-clickhouse-reader-password"]
        SA["GSA lakehouse-streaming<br/>roles/secretmanager.secretAccessor<br/>（仅写入密码 Secret）"]
    end
    subgraph K8S["GKE namespace lakehouse"]
        SEC["Kubernetes Secret<br/>clickhouse-credentials<br/>keys: password, reader_password"]
        ENV1["Pod env CH_WRITER_PASSWORD<br/>（server.yaml secretKeyRef）"]
        ENV2["Pod env CH_READER_PASSWORD"]
        XML["users.d/lakehouse.xml<br/>&lt;password from_env=...&gt;"]
    end
    subgraph DF["Dataflow worker"]
        PS["运行时读取 latest 版本<br/>--clickhouse_secret"]
    end
    SM2 -->|"make secrets / kubectl 同步"| SEC
    SM1 -->|"make secrets / kubectl 同步"| SEC
    SM1 -->|"SA 运行时读取"| PS
    SEC --> ENV1 --> XML
    SEC --> ENV2 --> XML
    SA -.-> PS
    NOTE["⚠️ ClickHouse Pod 自身不访问 Secret Manager：<br/>密码由 Kubernetes Secret 注入环境变量"]
    SEC -.-> NOTE
```

- **同步方式**：`make helm-install` 依赖 `make secrets`（[`Makefile`](../../../Makefile)），后者从 Secret Manager 读取两个 latest 版本并 `kubectl create secret generic clickhouse-credentials --from-literal=password=... --from-literal=reader_password=...`（`--dry-run=client -o yaml | kubectl apply -f -` 实现幂等更新）。
- **Chart 侧引用**：`server.auth.existingSecret: clickhouse-credentials`，`writer.passwordKey: password`，`reader.passwordKey: reader_password`；StatefulSet 用 `secretKeyRef` 把两个 key 注入容器 env；XML 用 `from_env` 引用。**Chart 与 values 不含任何明文密码**。
- **Dataflow 侧**：`ClickHouseWriter.setup()` 以 `projects/<project>/secrets/<secret_id>/versions/latest` 读取写入密码；由 `lakehouse-streaming` SA 的 `secretAccessor` 权限（[`iam.tf`](../../../infra/iam.tf)）控制。只读密码不授予 Dataflow。
- **轮换步骤**（[`operations.md`](../../operations.md) §5）：

```bash
# 1) 新增密码版本（保留旧版本便于回滚）
python -c 'import secrets; print(secrets.token_urlsafe(24), end="")' | \
  gcloud secrets versions add lakehouse-${ENVIRONMENT}-clickhouse-password --data-file=-

# 2) 同步到 K8s Secret（helm-install 也会调用秘密同步，但仅变更密码时手动执行更快）
make secrets

# 3) 滚动重启 server，使新环境变量生效（新 Pod 挂载新 Secret）
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse rollout status statefulset/clickhouse-server --timeout=10m

# 4) 重启 Dataflow 作业使 worker 重新读取 latest 密码
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs drain <JOB_ID> --region="$REGION" && make stream-deploy
# 5) 验证新密码可用后，再禁用旧 Secret 版本
```

- **安全边界提醒**：
  - 密码作为容器环境变量存在，Pod 内同 uid（101）进程可通过 `/proc/1/environ` 读取，集群管理员通过 `/proc` 或节点 root 也能看到。更强的做法是 K8s Secret 以文件挂载 + XML 引用文件/启动时读取，但会引入配置文件管理复杂度；当前设计在「无明文入库、无 Git 明文、RBAC 限制」下可接受。
  - 探针命令通过 `$CH_WRITER_PASSWORD` 环境变量传参（`clickhouse-client --password "$CH_WRITER_PASSWORD"`），密码不会出现在 `kubectl describe pod` 的命令行中；但 **exec 进容器后手工在命令行带密码** 会被进程列表/日志记录，排障时优先用 `clickhouse-client` 交互输入或环境变量引用。
  - K8s Secret 是 base64 而非加密；生产建议开启 etcd 加密或使用外部密钥管理（GKE 支持 KMS 加密 Secret），并限制命名空间 RBAC。Helm release 的 values 不含明文（仅 Secret 名）。

### 9.4 网络隔离与 TLS/PSC 缺口

| 层 | 当前措施 | 文件位置 | 缺口与建议 |
| --- | --- | --- | --- |
| 集群网络 | GKE 私有节点（无公网 IP）+ Cloud NAT 访问必要外网；私有控制面网段 + `master_authorized_cidrs` 白名单 | [`infra/gke.tf`](../../../infra/gke.tf)、`infra/variables.tf` | 生产核对 `master_authorized_cidrs` 收敛到办公网/VPN |
| 数据面入口 | Service 为 GKE **Internal LoadBalancer**，不暴露公网；生产 `loadBalancerSourceRanges: 10.0.0.0/8` | [`server.yaml`](../../../charts/clickhouse/templates/server.yaml)、[`values-prod.yaml`](../../../charts/clickhouse/values-prod.yaml) | `loadBalancerSourceRanges` 仅 L4 过滤，不是认证；未限制为精确子网 |
| Pod 级隔离 | NetworkPolicy：server 仅放行同实例组件与 `10.0.0.0/8` 到 8123/9000/9009/(9010)；keeper 仅放行同实例到 9181/9234 | [`networkpolicy.yaml`](../../../charts/clickhouse/templates/networkpolicy.yaml) | 9363 抓取端口未显式放行（需验证 GMP 抓取）；无 Egress 限制；依赖 Dataplane V2 执行策略 |
| 传输加密 | **无**：VPC 内明文 HTTP（8123）/native（9000）/复制（9009）/Keeper（9181/9234） | [`docs/security.md`](../../security.md) §4 说明 | 跨 VPC/混合云/多租户前必须补：ClickHouse TLS（`https_port` 8443 / `tcp_port_secure` 9440 + 证书经 K8s Secret 挂载，客户端 `secure=True`），或 Private Service Connect（PSC）+ 私有端点；Keeper 间与复制通道也建议内网隔离/TLS |
| 身份认证 | 用户名密码（XML users）；Keeper 未启用 ACL；无 mTLS | [`configmap-server.yaml`](../../../charts/clickhouse/templates/configmap-server.yaml) | 高合规场景评估 Keeper ACL、mTLS、ClickHouse 证书认证（`ssl_cert`/`X-ClickHouse-User` 通过代理） |
| 审计 | `system.query_log` 记录查询文本与来源地址；未配置集中审计导出 | — | 导出 `system.query_log`（如 Sink 到 BigQuery/GCS）满足审计要求；注意查询日志可能包含敏感 payload |

- **结论**：当前形态满足「仅在受信 VPC 内、内部使用」的最小暴露面要求，但**不是**零信任/跨边界方案。在 README 与安全文档中已明确记录此限制，课程中强调：任何跨 VPC、合作伙伴接入或公网代理需求出现时，先补 TLS/PSC，再谈开放。

### 9.5 容器加固与资源限制

| 控制 | 实现 | 生效对象 |
| --- | --- | --- |
| 非 root | `runAsNonRoot: true`，`runAsUser: 101`，`runAsGroup: 101`，`fsGroup: 101` | server & keeper Pod |
| 只读根文件系统 | `readOnlyRootFilesystem: true`，仅 `/var/lib/clickhouse`（PVC）、`/var/log/...`、`/var/run/clickhouse-server`、`/tmp`（emptyDir）可写 | server & keeper |
| 提权与能力 | `allowPrivilegeEscalation: false`，`capabilities.drop: ["ALL"]` | server & keeper |
| Seccomp | `RuntimeDefault` | server & keeper |
| 服务账号令牌 | Keeper `automountServiceAccountToken: false`；Server 需要 GSA（Workload Identity）以访问 lake 桶（如后续 GCS 表函数/回灌） | keeper / server |
| 探针与退出 | readiness/liveness（server exec `SELECT 1`，keeper TCP 9181）；`terminationGracePeriodSeconds` 180/60 | server / keeper |
| 资源限额 | requests/limits 见 4.7；`max_server_memory_usage_to_ram_ratio=0.8` | server / keeper |
| 镜像拉取策略 | `imagePullPolicy: IfNotPresent` + tag/digest 锁定 | 全部 |
| 节点安全 | Shielded VM（Secure Boot + Integrity Monitoring）、COS_CONTAINERD、专用节点 SA、自动修复/升级、维护窗口、ClickHouse 节点池独占污点且 `spot=false` | [`gke.tf`](../../../infra/gke.tf) |

### 9.6 供应链与 CVE 治理

| 阶段 | 措施 | 位置 |
| --- | --- | --- |
| 准入 | 仅允许官方 `clickhouse/clickhouse-server`、`clickhouse/clickhouse-keeper`；禁止 `:latest` | [`scripts/check-images.py`](../../../scripts/check-images.py)、CI |
| 锁定 | `make pin-images` 解析并回写多架构 manifest digest 到 `values.yaml`（`image.digest` / `keeper.image.digest`） | [`values.yaml`](../../../charts/clickhouse/values.yaml) |
| 扫描 | 镜像同步到 Artifact Registry，Artifact Analysis 推送即扫；无高危/严重漏洞才允许上线 | `infra/storage.tf`（仓库 + scanning API） |
| 强制 | 配置 attestor 后设 `enable_binary_authorization = true` | [`gke.tf`](../../../infra/gke.tf)、`variables.tf` |
| Python 依赖 | `apache-beam[gcp]==2.78.0`、`clickhouse-connect==1.14.0` 精确锁定；CI `pip-audit` 门禁 | [`requirements.txt`](../../../pipelines/streaming/requirements.txt)、`.github/workflows/ci.yml` |
| 自身代码 | 转换逻辑纯标准库，24 个单测覆盖边界；CI 必跑 | `pipelines/streaming/transforms.py`、`tests/` |
| CVE 响应 | 关注 ClickHouse security advisories → 改 tag → `make pin-images` → 扫描 → `helm upgrade` | [`docs/operations.md`](../../operations.md) §4.2 |

```bash
# 镜像同步、扫描与 digest 校验示例（需 Docker 与 gcloud，在仓库外/专用环境执行）
REGION=asia-east1
REPO=${REGION}-docker.pkg.dev/${PROJECT_ID}/lakehouse
docker pull clickhouse/clickhouse-server:26.3
docker tag  clickhouse/clickhouse-server:26.3 ${REPO}/clickhouse-server:26.3
docker push ${REPO}/clickhouse-server:26.3
gcloud artifacts docker images scan ${REPO}/clickhouse-server:26.3 --location=${REGION} --format=json

# 仓库内校验
python scripts/check-images.py charts/clickhouse/values.yaml
REQUIRE_DIGEST=1 python scripts/check-images.py charts/clickhouse/values.yaml
```

### 9.7 上线前安全检查清单（对应 security.md §7）

- [ ] `terraform.tfvars`：`deletion_protection = true`、`master_authorized_cidrs` 收敛到办公网/VPN 出口 IP
- [ ] `alert_notification_channel_ids` 已配置告警通知渠道
- [ ] `make pin-images` 已执行且 digest 已提交；`REQUIRE_DIGEST=1` 检查通过
- [ ] 镜像已通过 Artifact Analysis 扫描，无严重/高危漏洞
- [ ] 生产使用 `charts/clickhouse/values-prod.yaml`（多 shard / 多副本 / PDB / PodMonitoring）
- [ ] 生产 `general_spot = false`，ClickHouse 节点池 ≥ 2 节点
- [ ] Terraform state 已迁移到 GCS 远端并开启版本化
- [ ] Secret 版本已生成，`clickhouse-credentials` 仅存在于命名空间内，无明文密码进入 Git
- [ ] `pip-audit` 通过；单测与 `helm lint` / `terraform validate` CI 全绿
- [ ] （本课程补充）已验证 NetworkPolicy 下 9363 抓取正常；`reader` 配额与超时策略已评估；ILB 明文风险已记录并规划 TLS/PSC；`loadBalancerSourceRanges` 收敛到精确子网

### Lab 9：权限与暴露面验证

```bash
# 1) reader 账号：可以查询，不能写入/DDL
chr --query "SELECT currentUser() AS user, count() FROM lakehouse.events"
chr --query "INSERT INTO lakehouse.events (event_id,event_type,ts,source,payload) VALUES ('x','x',now64(3),'x','{}')"
#   → 预期报错：Cannot insert ... readonly mode / READONLY
chr --query "CREATE TABLE IF NOT EXISTS lakehouse.should_fail (x UInt8) ENGINE=MergeTree ORDER BY x"
#   → 预期报错：read-only 或无权限

# 2) 写入账号默认 profile 正常，且不能通过 SQL 管理用户（access_management=0）
ch --query "SHOW CREATE USER reader"   # 预期因 access_management=0 失败或提示无权限

# 3) default 用户仅本机可用：从 Pod 内可连；从集群外经 ILB 无密码访问应被拒绝
kubectl -n lakehouse exec clickhouse-server-0 -- clickhouse-client --query "SELECT currentUser()"   # localhost → default
LB_IP="$(kubectl -n lakehouse get svc clickhouse -o jsonpath='{.status.loadBalancer.ingress[0].ip}')"
echo "ILB IP: $LB_IP"
curl -sS -m 5 "http://${LB_IP}:8123/?query=SELECT%201" ; echo
#   → 预期认证失败（Authentication failed / default: authentication failed: password is incorrect）
curl -sS -m 5 "http://${LB_IP}:8123/?user=reader&password=${CH_READER_PW}&query=SELECT%20currentUser()" ; echo
#   → 预期返回 reader

# 4) Secret 与配置检查：确认明文密码未进入 values/ConfigMap
kubectl -n lakehouse get secret clickhouse-credentials -o jsonpath='{.data}' | tr ',' '\n' | sed 's/":.*/": <redacted>"/'
grep -n "password" charts/clickhouse/values*.yaml || echo "values 中无明文密码"

# 5) 容器安全上下文抽查
kubectl -n lakehouse get pod clickhouse-server-0 -o jsonpath='{.spec.securityContext}{"\n"}{.spec.containers[0].securityContext}{"\n"}'
```

**预期观察**：`reader` 查询成功、写入与 DDL 被拒绝；`default` 从 localhost 可以连接但经 ILB 无密码访问失败（因为 `users-default.xml` 将其限制在 `127.0.0.1/::1`）；`reader` 经 ILB 带正确密码查询成功；values 与 ConfigMap 无明文密码。

### 本篇官方参考

- 访问控制与 RBAC：[Creating Users and Roles（access-rights）](https://clickhouse.com/docs/operations/access-rights)
- 配置与 `from_env`：[Configuration Files](https://clickhouse.com/docs/operations/configuration-files)
- 网络/服务与 Keeper ACL：[ClickHouse Keeper（ACL 章节）](https://clickhouse.com/docs/guides/sre/keeper/clickhouse-keeper)
- 监控接口安全：[Prometheus 集成](https://clickhouse.com/docs/integrations/prometheus)
- GKE：Workload Identity（`https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity`）、NetworkPolicy（`https://cloud.google.com/kubernetes-engine/docs/how-to/network-policy`）、Private Service Connect（`https://cloud.google.com/vpc/docs/private-service-connect`）
- 仓库内：[docs/security.md](../../security.md)

### 本章自测

<details>
<summary>1. 为什么 `reader` 的 `readonly` 是 1 而不是 2？两者区别？</summary>

`readonly=1` 禁止写操作、DDL 以及修改设置；`readonly=2` 允许在只读账号下修改会话级设置（如 `max_threads`、`max_execution_time`）。对 BI/临时查询账号用 1 更严格，防止通过设置调整绕过资源/行为限制。
</details>

<details>
<summary>2. 密码在 Kubernetes Secret 与环境变量中，有哪些残余风险？如何加强？</summary>

K8s Secret 仅 base64（未加密时）且任何可读取该命名空间 Secret 的主体可见；环境变量在容器内同 uid 进程可通过 `/proc` 读取，`kubectl exec` 或节点 root 也可获取。加强：启用 etcd/KMS 加密与最小 RBAC、Secret 以文件挂载减少环境变量暴露面、缩短轮换周期、启用审计日志、网络隔离降低被入侵后的横向利用。
</details>

<details>
<summary>3. 当前部署的传输层有什么已知缺口？如何补齐？</summary>

VPC 内 ILB 到 ClickHouse 是明文 HTTP/native，复制与 Keeper 通道也未加密。补齐：在 ClickHouse 配置 `https_port`/`tcp_port_secure` 并挂载证书 Secret（客户端 `secure=True`），或通过 Private Service Connect 暴露私有端点、限制跨 VPC 访问；同时对 Keeper/复制通道做网络隔离与必要时的 TLS/mTLS；完成前不得跨信任域开放。
</details>

<details>
<summary>4. 为什么 `default` 用户必须在 `users-default.xml` 中使用 `replace="replace"`？还有哪些默认用户风险？</summary>

镜像默认 `users.xml` 中 `default` 的 `<networks>` 含 `::/0` 且无密码；ClickHouse 合并配置时若不替换 networks 元素，会保留原有 `::/0`，导致远程无密码可访问。使用 `replace="replace"` 替换为空密码 + 仅本机。其他风险：确保不手工修改 ConfigMap 放开网络、Pod 内 `default` 仅作本地调试、定期审计 `system.users` 与 `system.query_log` 的 `initial_user` 来源。
</details>

---

## 第 10 章 专家进阶：执行管道、合并调度、复制日志、并行副本与容量规划

> 本章面向需要在生产「压榨性能、定位疑难问题、做容量决策」的读者。所有参数请以 26.3 的 `system.settings` / `system.merge_tree_settings` 实际值为准，这里给出原理、默认量级与调优思路。

### 10.1 查询管道与 Analyzer 内部原理

```mermaid
flowchart TB
    subgraph PARSE["1. 解析与分析"]
        P1["Parser → AST"] --> P2["Query Tree（新 Analyzer）<br/>名称解析、类型推导、常量折叠"]
        P2 --> P3["AST/Query Tree 级优化<br/>谓词下推、子查询展开、别名替换"]
    end
    subgraph PLAN["2. 规划与优化"]
        P3 --> P4["Query Plan（逻辑计划）<br/>ReadFromMergeTree → Filter → Aggregating → Sorting → Limit"]
        P4 --> P5["索引与裁剪：分区 → 主键 granule → 跳数索引<br/>PREWHERE 选择、JOIN 重排、分布式下推"]
    end
    subgraph EXEC["3. 管道执行（Pipeline）"]
        P5 --> P6["PipelineExecutor<br/>多线程流水线算子：Source / Expression / Filter /<br/>Aggregating / Join / Sorting / Limit / Resize"]
        P6 --> P7["Block 流（列向量，max_block_size 行）<br/>向量化函数、SIMD、按 granule 流式处理"]
        P7 --> P8["输出或提交到 Distributed 协调节点二次汇总"]
    end
```

- **新 Analyzer**：在 26.3 已默认启用并是未来唯一实现；复杂查询出现新旧行为差异时用 `EXPLAIN QUERY TREE` 与 `EXPLAIN SYNTAX` 对比；历史实验开关名可在 `system.settings` 中按 `analyzer` 关键字检索（不同小版本曾用 `allow_experimental_analyzer` / `enable_analyzer`）。
- **Pipeline 算子**：每个算子可多实例（并行度）并用 `Resize` 连接不同并行度的上下游；`EXPLAIN PIPELINE` 可看到 `Resize`、`Aggregating` 等算子的数量，排查「只有 1 个线程在聚合」这类问题。
- **块大小**：`max_block_size`（默认约 6.5 万行）是算子间传递的 block 大小，影响缓存局部性与内存；`max_insert_block_size`（默认约 100 万行）决定插入块大小。
- **算子级剖析**：开启 `log_processors_profiles=1` 后，`system.processors_profile_log` 记录每个算子的输入输出行数/耗时/内存；配合 `EXPLAIN ANALYZE`（真实执行并标注算子耗时）定位瓶颈。`system.trace_log`（采样堆栈，`trace_log` 默认开启）用于 CPU 热点。

### 10.2 Part 合并调度器（Merge Scheduler）

- **后台池**：merge 由 `background_pool_size` 等配置的后台线程池执行；每个线程在同一时间处理一个 merge/mutation 任务。merge 选择器周期性挑选可合并的 part（`merge_selecting_sleep_ms` 控制间隔），按大小/层级（`level`）与分区进行合并。
- **为什么不会无限合并**：受 `max_bytes_to_merge_at_max_space_in_pool`（默认约 150 GB，官方文档描述）约束，超过该大小的 part 不再参与普通合并（避免长时间占用 IO，也允许超大分区保留多个 part）；`min_bytes_for_wide_part` 控制小 part 使用紧凑（compact）还是宽（wide）格式；`min_rows_for_wide_part` 等协同。
- **TTL merge**：过期的 TTL 由后台 TTL merge 任务按 `merge_with_ttl_timeout`（默认 14400 秒 = 4 小时，部分版本允许更小）检查与执行；这也是为什么「TTL 不是精确删除」。
- **mutation**：mutation 队列按表串行执行，与 merge 竞争后台池；大量 mutation 会拖慢复制与合并，这是 8.4「避免高频 mutation」的根本原因。
- **调优原则**：优先通过「批量写入 + 合理分区（月/周）」减少 part 生成速率；只有当确认 IO 富余且 part 积压时才评估增大后台线程/merge 上限；不要盲目调大 `parts_to_throw_insert`。

```sql
-- 查看当前 MergeTree 相关设置（只读）
SELECT name, value, default, description
FROM system.merge_tree_settings
WHERE name IN ('index_granularity', 'parts_to_delay_insert', 'parts_to_throw_insert',
               'max_bytes_to_merge_at_max_space_in_pool', 'merge_with_ttl_timeout',
               'min_bytes_for_wide_part', 'min_age_to_force_merge_seconds', 'replicated_deduplication_window')
ORDER BY name;
```

### 10.3 复制日志条目、Keeper 路径与插入去重

```mermaid
flowchart TB
    subgraph KEEPER["Keeper 路径 /clickhouse/tables/{shard}/db/table/"]
        L["log/ —— 共享复制日志（log_max_index）"]
        R["replicas/{replica}/<br/>queue、log_pointer、metadata、columns"]
        B["blocks/ —— 插入 block 去重指纹（窗口 100）"]
        Q["quorum/ —— 插入 quorum 状态"]
        M["metadata + table shared metadata"]
    end
    W["写入副本：INSERT"] -->|"1. 生成 block_id（内容/去重 token）"| B
    W -->|"2. 分配 block number 并写本地 part"| P["本地磁盘 part"]
    W -->|"3. 写复制日志条目到 log/（如 GET_PART）"| L
    R2["其他副本 replica-1"] -->|"4. 轮询 log/，从 log_pointer 取新条目入队"| R
    R2 -->|"5. 通过 9009 从源副本拉取 part"| P
    R2 -->|"6. 校验 checksum 后挂载，更新 log_pointer"| R
```

**复制日志条目类型**（`system.replication_queue.type`）：`GET_PART`（从源副本拉取 part）、`MERGE_PARTS`（合并任务由 leader 分配后各副本执行）、`MUTATE_PART`（mutation 应用到 part）、`DROP_RANGE`（删除指定 block number 范围的 part，用于清理/回滚）、`ALTER_METADATA`（表结构元数据变更）、`ATTACH_PART` 等。理解条目类型有助于从 `system.replication_queue` 直接判断卡在哪类操作。

**插入去重**：

- Replicated 表默认 `insert_deduplicate=1`，每个 INSERT block 生成 `block_id`（基于内容哈希或 `insert_deduplication_token`），记录在 Keeper 的 `blocks/` 路径；重复提交同一 block 会被忽略。
- 窗口：`replicated_deduplication_window`（默认 100 个 block）与 `replicated_deduplication_window_seconds`（旧版本/新版本默认 7 天，视版本）；超出窗口的重放不再去重。
- 与 ReplacingMergeTree 的关系：block 去重防「原样重试」；Replacing 防「内容/分组变化后的重复行」，二者互补（见 5.6）。
- 排查：`system.replication_queue` 看 `type`/`last_exception`；`system.replicas` 的 `log_pointer` 与 `log_max_index` 差值；Keeper 路径用 `SELECT * FROM system.zookeeper WHERE path='/clickhouse/tables/0/lakehouse/events_local'`（或 `path='/clickhouse/tables/...'` 加 `IN` 查询）检查节点是否存在与大小。

### 10.4 分布式 DDL（`ON CLUSTER`）

- 原理：协调节点把 `CREATE/ALTER/DROP ... ON CLUSTER lakehouse` 写入 Keeper 的任务队列（`/clickhouse/task_queue/ddl`，见 [`configmap-server.yaml`](../../../charts/clickhouse/templates/configmap-server.yaml) 的 `distributed_ddl.path`），每个节点轮询并执行，结果写回队列状态。
- 本仓库使用：`make ddl` 以 `--multiquery` 执行 [`sql/clickhouse/001_init.sql`](../../../sql/clickhouse/001_init.sql)，所有语句带 `ON CLUSTER lakehouse`，一条命令下发到所有 shard/replica。
- 运维要点：
  - `system.distributed_ddl_queue` 查看各节点执行状态与耗时；`distributed_ddl_task_timeout`（默认 180s）控制客户端等待上限，超时不代表失败（任务可能仍在队列执行），需查队列确认，配合 `IF NOT EXISTS` 重试保证幂等。
  - 节点离线时 DDL 任务会在队列中等待该节点恢复；长期离线节点可能导致队列积压。扩容新 shard 后 `ON CLUSTER` 自动覆盖新节点。
  - **DDL 与数据写入的并发**：`ALTER` 结构变更在旧版本节点上可能延迟应用，滚动升级期间避免执行新类型/新引擎 DDL。
  - 复制表建表：`CREATE TABLE ... ON CLUSTER` 在已有同名表节点上是幂等的（`IF NOT EXISTS` 或加入新副本）；`Replicated` 表在 Keeper 中共享元数据，复制路径由 `{shard}`/`{replica}` 宏决定。

### 10.5 Projections vs Materialized Views：怎么选

| 维度 | Projection（投影） | Materialized View（MV） |
| --- | --- | --- |
| 本质 | 同一张表的隐藏副本（不同排序/预聚合），随原表 merge 自动维护 | 独立目标表 + 写入触发器（独立 merge、独立 TTL、独立复制） |
| 查询使用 | 优化器自动选择，SQL 不改 | 需显式查询目标表/分布式包装 |
| 存储与复制 | 与主表共享 part 维护逻辑，存储放大；Replicated 表投影随表复制 | 独立表，可单独设分区/TTL/副本/引擎；写入放大（双写） |
| 历史数据 | `MATERIALIZE PROJECTION` 回填 | 需手工 `INSERT SELECT` 回填 |
| 适用 | 同一表多个过滤/排序路径（按非主键列过滤）、轻量预聚合 | 跨表/复杂聚合、看板预聚合、跨 shard 聚合（配 Distributed）、漏斗/去重状态 |
| 限制 | 投影数量有限、查询改写非任意（需匹配聚合/排序模式）；`FINAL` 与轻量删除投影行为需注意 | MV 源表写入同步阻塞、回填复杂、源表 Replacing 重复问题需处理 |
| 本仓库 | 未使用 | 推荐用于 GMV/漏斗等看板（第 7 章） |

**经验法则**：访问模式是「同一明细表换个维度过滤波器」优先考虑 projection 或二级 MV；访问模式是「预聚合指标/状态机/跨表关联」用 MV；两者都不要滥建（每个额外结构都会放大写入/合并/复制成本）。

### 10.6 并行副本（Parallel Replicas）

- **概念**：传统 Distributed 查询把每个 shard 的查询发给该 shard 的**一个**副本；并行副本允许在一个查询中同时利用同 shard 的多个副本（或更多节点）分担扫描任务，由协调节点统一合并部分结果，用来加速**单副本扫描密集**的大查询（大表全表/大范围聚合、单 shard 场景）。
- **现状（26.3）**：相关能力持续演进，设置名与行为在不同版本之间有变化（如 `max_parallel_replicas`、`parallel_replicas_*` 系列）。启用前：
  1. 在 `system.settings` 中检索实际可用的 `parallel_replicas`/`max_parallel_replicas` 设置及其说明；
  2. 确认表为 Replicated 表且复制延迟健康（并行副本对落后副本的读取一致性需评估）；
  3. 在预发环境验证正确性（`FINAL`、聚合、JOIN、LIMIT、子查询等复杂查询的支持范围可能有限）；
  4. 评估对网络与副本负载的影响（读放大到所有副本）。
- **与本仓库的关系**：生产 2 shard × 2 replica，每个 shard 有 2 副本可用于读分担；但流式写入与 `FINAL` 场景下先确认复制延迟，再考虑开启；默认不启用。

### 10.7 分层存储与多磁盘（Tiered Storage / Multi-disk）

```xml
<!-- 示例：storage_configuration（当前 Chart 未配置，仅作设计参考） -->
<clickhouse>
  <storage_configuration>
    <disks>
      <local_hot><path>/var/lib/clickhouse/</path></local_hot>
      <gcs_cold>
        <type>s3</type>
        <endpoint>https://storage.googleapis.com/<bucket>/clickhouse-cold/</endpoint>
        <access_key_id from_env="GCS_HMAC_KEY"/>
        <secret_access_key from_env="GCS_HMAC_SECRET"/>
        <metadata_path>/var/lib/clickhouse/disks/gcs_cold/</metadata_path>
        <cache_enabled>true</cache_enabled>
        <data_cache_max_size>...</data_cache_max_size>
      </gcs_cold>
    </disks>
    <policies>
      <tiered>
        <volumes>
          <hot><disk>local_hot</disk></volume>
          <cold><disk>gcs_cold</disk></volume>
        </volumes>
      </tiered>
    </policies>
  </storage_configuration>
</clickhouse>
```

- 使用：建表/改表 `SETTINGS storage_policy='tiered'`，TTL 规则 `TTL toDateTime(ts) + INTERVAL 30 DAY TO VOLUME 'cold'` 或 `TO DISK 'gcs_cold'`，把冷数据从本地 `premium-rwo` PVC 搬到 GCS（S3 API 兼容，需 HMAC key）。
- 权衡：GCS 冷数据查询延迟高、按请求计费；本地缓存（cache）缓解热点；`premium-rwo` 容量压力降低。当前仓库采用「90 天 TTL 本地 + bronze/Iceberg 作为冷存储与事实源」的更简单架构；若热数据保留期延长、PVC 成本上升，再评估分层存储。
- 凭据注意：Workload Identity 的 GSA（`lakehouse-clickhouse`）给的是 `storage.objectViewer`，但 S3 兼容磁盘需要 HMAC key（无身份联邦），需单独创建 HMAC Secret 并注入，增加密钥管理面；且当前 GSA 只有 viewer 权限，写入冷数据需 `objectCreator/admin` 权限评估。

### 10.8 容量规划数学（含本仓库实算）

**① 存储容量**

```text
单条事件压缩后大小 ≈ 原始大小 ÷ 压缩比（典型事件 JSON 文本 3–6×；高重复 payload 可到 8–10×；以实测 system.parts 的 compressed/rows 为准）
每日压缩数据量（全量一份） = events/s × 86400 × 压缩后单条字节
90 天单份数据量 = 每日压缩数据量 × 90
单 shard 单副本磁盘需求 = 单份数据量 ÷ shards × (1 + 余量 20%~30%)
集群总磁盘需求 = 单 shard 单副本需求 × shards × replicas
```

**示例（本仓库生产 overlay 校核）**：假设 500 events/s、平均 600 B/事件、压缩比 4:1（150 B/事件）、90 天 TTL、2 shard × 2 replica：

| 项 | 计算 | 结果 |
| --- | --- | --- |
| 日行数 | 500 × 86 400 | 4 320 万行/天 |
| 日原始数据 | 4 320 万 × 600 B | ≈ 25.9 GB/天 |
| 日压缩数据 | 25.9 GB ÷ 4 | ≈ 6.5 GB/天（全量一份） |
| 90 天单份 | 6.5 GB × 90 | ≈ 583 GB |
| 单 shard 单副本（含 20% 余量） | 583 ÷ 2 × 1.2 | ≈ 350 GB |
| 总磁盘（2 replica，含余量） | 350 GB × 2 shard × 2 replica | ≈ 1.40 TB |
| 当前生产 PVC 容量 | 500 GiB × 4 Pod | ≈ 2.15 TB（约 65% 占用，可接受） |
| 每事件磁盘成本口径 | 总磁盘 ÷ 90 天 ÷ 86400 ÷ 500 | ≈ 0.36 KB/事件（含副本与余量） |

> 若流量升到 2 000 events/s（4×），总需求约 5.6 TB，500 GiB × 4 的 2.15 TB 不足：优先扩容 PVC（如 1.5 TiB × 4 ≈ 6 TB）或缩短 TTL / 增加 shard；若升到 10 000 events/s（20×），单副本单 shard 已约 7 TB，需要 8 shard 以上并配合 tiered storage 或缩短热保留期。以上以 **实测压缩后字节/行** 修正：上线后用 `sum(bytes_on_disk) / sum(rows)` 与 `system.parts` 的 `data_compressed_bytes` 反推真实参数再重算。

**② 内存容量**

```text
进程内存上限 ≈ 容器 memory limit × max_server_memory_usage_to_ram_ratio(0.8)
单 Pod 可用查询内存 ≈ 进程上限 − merge/缓存/系统开销（经验取 60%~70%）
单查询内存 ≈ GROUP BY 键基数 × (键+状态大小) × 1.5~2（哈希表开销） + 读取块缓冲
并发查询数 ≈ 单 Pod 可用查询内存 ÷ 单查询典型内存 × Pod 数（同时受 max_concurrent_queries 限制）
```

示例：生产 limit 24Gi → server 上限 ≈ 19.2 GiB；预留 30% 给 merge/缓存 → 查询可用 ≈ 13 GiB；看板查询典型 50–200 MB → 理论可并发 60+，但受 `max_concurrent_queries=100`、CPU（6 核 × 4 Pod）与 `max_threads` 约束，实际按 20–40 并发设告警水位更稳妥。大查询（`uniqExact` 高基数、大 JOIN、`FINAL` 宽表）单查询可达数 GiB → 用 `max_memory_usage` 限制 + MV 降维。

**③ Part 与写入压力**

```text
INSERT 速率（批/秒） ≈ 活跃 Dataflow 分片键数 ÷ 窗口/缓冲刷新周期 × worker 数（低流量时由 max_buffering 决定）
每批生成 part 数 ≈ 1（每触及分区一个）
单分区 part 生成速率 = INSERT 速率 × 触及该分区的比例 ÷ shard 数
merge 稳态目标：单分区活跃 part 数保持在数十以内（告警 >150，危险 >300）
```

示例（本仓库默认参数）：`clickhouse_shards=64`、`clickhouse_window_seconds=4`、`clickhouse_max_buffering_seconds=2`、`clickhouse_batch_size=5000`、`STREAM_MAX_WORKERS=2`。低流量（500 events/s）下每个分片键 2s 内仅约 15–16 行，远未到 5000，因此几乎每个活跃分片键每 2s 触发一次写入：每 worker 最多约 32 批/秒，2 workers ≈ 64 批/秒，平均分到 2 shard ≈ 每 shard 32 part/秒（按分片键全部活跃估算）——**这正是 part 压力的主要来源**。优化方向：降低 Dataflow 分片键数量（`--clickhouse_shards`）或增大 `max_buffering_duration_secs`/`batch_size`，把批次数压到个位数/秒；上线后以 `ClickHouseAsyncMetrics_MaxPartCountForPartition` 与 `system.part_log` 验证。

**④ 查询 QPS 与扩容杠杆**

| 瓶颈 | 观测指标 | 扩容/优化杠杆 |
| --- | --- | --- |
| 写入吞吐 | `FailedInsertQuery`、`system.distribution_queue`、`queue_size` | 增加 shard、增大批量、关闭 `insert_distributed_sync`（权衡延迟） |
| 存储容量 | `system.disks` 使用率 | 扩容 PVC、缩短 TTL、tiered storage、增加 shard |
| 查询并发/CPU | `ClickHouseMetrics_Query`、`query_log` 耗时、节点 CPU | MV 预聚合、减少 `FINAL`、增加副本（读扩展）或 shard、合理设置 `max_threads` |
| 内存 | `MemoryTracking`、OOMKill | 降低单查询内存上限、外部聚合溢写、MV、增加内存 limit |
| 复制延迟 | `absolute_delay`、`queue_size` | 检查磁盘/网络、优化批量、增加副本/节点 |

### 10.9 性能排障方法论

```mermaid
flowchart TD
    S["现象：慢 / 超时 / 报错 / 资源高"] --> Q1["1. 定界：写入还是查询？<br/>（FailedInsertQuery / query_log / 新鲜度 lag）"]
    Q1 -->|"写入"| W1["看 part 速率与 merge：system.part_log / merges / MaxPartCountForPartition"]
    W1 --> W2{"Keeper/复制健康？"}
    W2 -->|"异常"| W3["按 8.2 / 8.8 处理复制/Keeper"]
    W2 -->|"正常"| W4["批量/分片键/分区策略、Distributed 队列、磁盘 IO"]
    Q1 -->|"查询"| R1["2. 找最慢/最耗资源 SQL：query_log（耗时、memory_usage、read_rows）"]
    R1 --> R2["3. EXPLAIN indexes=1：Partition / PrimaryKey / SkipIndex 裁剪比例"]
    R2 -->|"裁剪差"| R3["改写谓词或调整排序键/MV/跳数索引"]
    R2 -->|"裁剪好"| R4["4. EXPLAIN ANALYZE / processors_profile_log：<br/>读多、聚合慢、JOIN 爆内存、排序/Sort 溢写？"]
    R4 -->|"FINAL 代价"| R5["减小 part 数 / 分区内 FINAL / argMax / MV"]
    R4 -->|"聚合/去重"| R6["uniqExact→uniqCombined、预聚合、限制时间范围"]
    R4 -->|"JOIN"| R7["小表在右、过滤下推、字典、join_algorithm"]
    R5 --> V["5. 修复后回归：query_log 前后对比 + 观察指标"]
    R6 --> V
    R7 --> V
    R3 --> V
    W4 --> V
    V --> D["6. 固化：SQL 模板/告警阈值/容量规划更新"]
```

**方法论要点**：先定界（写 vs 读 vs 资源）、再量化（用了多少 granule/内存/时间）、后假设、最后验证；每次只改一个变量并记录前后指标；生产变更先在低峰或单副本验证。

### 10.10 ClickHouse 25/26 相关能力与注意事项

| 能力 | 价值 | 成熟度/注意事项（26.3 视角） |
| --- | --- | --- |
| `JSON` 数据类型 | 半结构化字段以子列存储、可按路径过滤与类型提示，避免全量 `JSONExtract` | 25.3 起 OSS 生产可用；需关注动态路径上限（`max_dynamic_paths` 默认 1024）、与旧版本/备份兼容性、磁盘布局变化；本仓库当前仍采用 `String` + 函数，升级前做兼容测试 |
| Lightweight DELETE | 避免 `ALTER DELETE` 重写所有列文件，用 `_row_exists` 掩码 | 已是常规能力；大量删除仍会生成 mutation，影响后续读性能；优先 `DROP PARTITION` |
| Parallel Replicas | 单查询利用同 shard 多副本分担扫描，加速大查询 | 设置与限制随版本演进；上线前在预发验证正确性与复制一致性 |
| Projections | 不改 SQL 的自动加速（不同排序路径/预聚合） | 存储放大、维护成本；注意与 lightweight delete、`FINAL` 的交互 |
| CoalescingMergeTree 等新引擎 | 稀疏更新场景替代 Replacing 的多列合并 | 新引擎先评估稳定性与备份/回滚兼容性 |
| 新 Analyzer（默认） | 更完整、标准的 SQL 语义与优化 | 复杂查询新旧行为差异用 `EXPLAIN QUERY TREE` 验证 |
| 全文检索/文本索引、查询条件缓存等 | 文本过滤与重复查询加速 | 评估实际收益与写入开销后再启用 |
| Iceberg / 对象存储集成 | ClickHouse 直接查询数据湖（`iceberg`/`s3`/`gcs` 表函数/引擎） | 需凭据（S3/HMAC 或 GCS 集成）与网络；本仓库当前通过 Dataflow 写入，不直接读湖 |
| ClickStack / 可观测性套件 | 日志/指标/Trace 可观测 | 增加自托管组件与 CVE 面，与仓库「最小自托管面」冲突，需评审 |

> 使用新特性的总原则：**生产升级只看官方 Release Notes 与 Security Advisories；先在预发验证（`helm template` + 预发集群 + 回归 SQL）；保持 digest 锁定与可回滚；不混用未被广泛验证的实验性设置。**

### 本篇官方参考

- 查询分析与管道：[EXPLAIN Statement](https://clickhouse.com/docs/sql-reference/statements/explain)、[Session Settings](https://clickhouse.com/docs/operations/settings/settings)
- MergeTree 设置与合并：[MergeTree engine](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree)、[Server Settings](https://clickhouse.com/docs/operations/server-configuration-parameters/settings)、[system.merge_tree_settings](https://clickhouse.com/docs/operations/system-tables/merge_tree_settings)
- 复制机制与日志：[Data Replication](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication)、[replication_queue](https://clickhouse.com/docs/operations/system-tables/replication_queue)
- 分布式 DDL：[Distributed DDL](https://clickhouse.com/docs/sql-reference/distributed-ddl)、[distributed_ddl_queue](https://clickhouse.com/docs/operations/system-tables/distributed_ddl_queue)
- 投影：[Projections](https://clickhouse.com/docs/sql-reference/statements/alter/projection)
- 分层存储与 GCS：[GCS 集成](https://clickhouse.com/docs/integrations/gcs)、[MergeTree engine（storage policy）](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree)
- 新特性：[JSON Data Type](https://clickhouse.com/docs/sql-reference/data-types/newjson)、[Lightweight DELETE](https://clickhouse.com/docs/sql-reference/statements/delete)
- 社区/厂商实践：Altinity Blog（`https://altinity.com/blog/`）、ClickHouse Blog（`https://clickhouse.com/blog/`）

### 本章自测

<details>
<summary>1. 为什么 `EXPLAIN PIPELINE` 中会出现 `Resize`？</summary>

Pipeline 中不同算子的并行度可能不同（如源读取线程数与聚合线程数），`Resize` 算子负责在并行度不同的上下游之间重新分配数据块/线程。
</details>

<details>
<summary>2. Keeper 中 `/clickhouse/tables/{shard}/db/table/blocks` 的作用是什么？</summary>

存储最近插入 block 的去重指纹（block_id），用于 Replicated 表在 `insert_deduplicate=1` 时识别重复的 INSERT 块，防止重试导致重复写入；窗口由 `replicated_deduplication_window` 等设置控制。
</details>

<details>
<summary>3. 一个 90 天保留的 1 000 events/s 事件流，按 600 B/事件、4:1 压缩、2 shard × 2 replica、20% 余量，需要多少磁盘？</summary>

日压缩全量 = 1000×86400×150 B ≈ 12.96 GB；90 天 ≈ 1.17 TB；单 shard 单副本含余量 ≈ 1.17/2×1.2 ≈ 0.70 TB；总磁盘 ≈ 0.70×2×2 ≈ 2.8 TB（约 2.6 TiB）。对比当前 4×500 GiB≈2.15 TB 不足，需要扩到每 Pod 约 1 TiB 或缩短 TTL/增加 shard。
</details>

<details>
<summary>4. 什么时候该用 projection，什么时候该用 MV？</summary>

同一明细表的另一种过滤/排序路径（如按非主键列过滤）或轻量预聚合优先 projection（自动生效、SQL 不改）；跨表、复杂状态聚合（`uniq`/`argMax`/漏斗）、需要独立 TTL/分布式包装的看板用 MV。两者都会放大存储/写入，不宜滥用。
</details>

<details>
<summary>5. 开启 parallel replicas 前至少要验证什么？</summary>

实际版本的设置名与默认值；表是 Replicated 且复制延迟健康；关键查询（`FINAL`、聚合、JOIN、LIMIT、子查询）结果的正确性；对副本与网络的额外负载；以及关闭开关的回退方案。
</details>

---

## 第 11 章 实验总览与结业项目

### 11.1 实验与仓库映射总表

| 实验 | 所在章节 | 仓库命令 / 入口 | 你会验证什么 | 关键预期 |
| --- | --- | --- | --- | --- |
| Lab 1 连接与 SQL 基础 | 第 1 章 | `make ddl`、`ch` 函数、`clickhouse-client` exec | 账号、版本、集群拓扑、表结构 | `system.clusters` 1×1（dev）/ 2×2（prod）；`events` 为 Distributed |
| Lab 2 Part/合并/TTL | 第 2 章 | `ch` 建 `training.parts_lab`、`OPTIMIZE ... FINAL` | part 生命周期、level、TTL | 3 个 level 0 part → 合并为 1 个；过期行被 TTL 清除 |
| Lab 3 建模与 JSON | 第 3 章 | `training.orders_local`、`payload` JSON 提取 | Replacing 去重、FINAL/argMax、JSON 函数 | 无 FINAL 可能 2 行；FINAL/argMax 只保留最新 |
| Lab 4 部署与滚动重启 | 第 4 章 | `helm template`、`kubectl exec`、`kubectl rollout restart statefulset/clickhouse-server` | 配置合并、macros、序号映射、滚动重建 | `system.macros` 显示 shard/replica；PVC 保留数据 |
| Lab 5 写入与复制队列 | 第 5 章 | `training.events_lab`、`system.parts/replicas/replication_queue` | 小批 part、重复写入、FINAL 去重、复制状态 | `count()` vs `count() FINAL` 差异；`is_readonly=0` |
| Lab 6 查询优化 | 第 6 章 | `EXPLAIN indexes = 1`、`system.query_log` | 分区裁剪、主索引前缀、跳数索引 | `Parts`/`Granules` 显著下降；`SelectedMarks` 对比 |
| Lab 7 MV 与 GMV 看板 | 第 7 章 | `training.orders_state_mv`、`order_state_1m_mv` | MV 在本地表触发、argMaxMerge 去重 | 重复事件后 GMV 不翻倍 |
| Lab 8 运维实操 | 第 8 章 | `port-forward` 9363、`system.*`、`DELETE`、`BACKUP` | 指标端点、复制/合并/变更观察、备份演练 | `/metrics` 有 `ClickHouse*` 指标；mutation 完成 |
| Lab 9 安全验证 | 第 9 章 | `chr`、`curl ILB:8123`、`kubectl get secret` | reader 只读、default 锁定、无明文密码 | reader 写入被拒；匿名 ILB 访问失败 |

### 11.2 结业项目：为「订单实时大屏」交付一套可运维方案

**任务**：假设业务要求新增以下能力——(1) 秒级「今日 GMV / 支付订单数 / AOV」大屏，20 并发刷新；(2) 按国家、商品 Top-10 的分钟榜；(3) 加购→下单→支付 7 天漏斗；(4) 数据新鲜度监控与告警；(5) 能回放历史 7 天数据补正。

**交付清单与验收标准**：

| 交付物 | 要求 | 验收方式 |
| --- | --- | --- |
| 数据模型 DDL | 只用 ClickHouse 26.3 合法 SQL；MV 建在 `*_local` 表上；包含回填 SQL；含注释说明排序键/分区/引擎选择 | `clickhouse-client --multiquery` 在 `training` 库成功执行 |
| 看板查询集 | 覆盖 GMV（分钟/国家）、Top-N、漏斗、新鲜度、重复率；对高并发查询使用预聚合 MV | 每条 SQL 在样本数据上返回正确结果；`EXPLAIN indexes=1` 显示有效裁剪 |
| 回灌与对账方案 | 说明如何从 bronze 回灌、如何日终对账 MV 与明细 | 文档 + 至少一次从文件/表函数导入模拟验证 |
| 监控与告警 | 至少 5 条告警（失败 INSERT、复制延迟、单分区 part 数、并发查询、磁盘）含阈值与处置 | 对照 8.9 指标表；能用 `/metrics` 或 `system.*` 复现 |
| 容量评估 | 按 1 000 events/s、90 天、2×2 规格计算存储/内存/part 压力，给出扩容建议 | 按 10.8 公式算出结果并说明假设 |
| 安全与变更 | 说明读写账号权限、密钥轮换、TLS 缺口、升级/回滚步骤 | 对照第 8/9 章检查清单逐项打勾 |
| 故障演练 | 演练一次：停 Keeper（dev）观察只读 → 恢复；或删除一个 server Pod 观察副本补齐 | 记录 `system.replicas` 前后变化与恢复时间 |

**参考评分维度**：正确性（建模与 SQL 无逻辑错误）40%、性能（裁剪/预聚合/资源设置）20%、可运维性（监控/回滚/回灌）20%、安全性（权限/密钥/网络）20%。

---

## 附录 A 命令与 SQL 速查表

### A.0 一图速记（思维导图）

```mermaid
mindmap
  root((ClickHouse 实战))
    基础
      列存与行存
      类型与 SQL
    存储内核
      Part 与 Partition
      Granule 与稀疏索引
      Merge 与 TTL
    建模
      排序键最左前缀
      LowCardinality
      FINAL 与 argMax
      物化视图
    部署
      Keeper 与 Raft
      StatefulSet 序号映射
      ILB 与 NetworkPolicy
      PodMonitoring
    写入
      批量与缓冲
      Distributed 同步写入
      at-least-once 幂等
    查询优化
      EXPLAIN indexes
      PREWHERE
      JOIN 与字典
      内存与配额
    运维
      复制健康
      合并与 mutation
      备份回灌
      告警与 Playbook
```

### A.1 仓库命令（Makefile）

```bash
make tf-apply                         # 创建/更新 GCP 基础设施
make bootstrap                        # 创建 BigLake catalog + 生成 Secret 版本 + 发布批处理代码
make secrets                          # Secret Manager → K8s Secret clickhouse-credentials
make pin-images                       # 解析并回写镜像 digest 到 charts/clickhouse/values.yaml
make helm-install                     # 安装/升级（dev）：内部自动先执行 make secrets
make helm-install VALUES_FILE=charts/clickhouse/values-prod.yaml   # 生产 overlay
make ddl                              # 执行 sql/clickhouse/001_init.sql（ON CLUSTER）
make kubeconfig                       # 获取 GKE 凭据
make smoke                            # 向 Pub/Sub 发布一条测试事件
make stream-deploy / stream-update    # 提交 / 原地更新 Dataflow 作业
make batch-run / maintenance-run      # 手动触发 bronze→Iceberg / Iceberg 维护
make test / lint / cve                # 单测 / 静态检查 / pip-audit
```

### A.2 常用 kubectl / helm / gcloud

```bash
kubectl -n lakehouse get pods,pvc,svc -o wide
kubectl -n lakehouse logs clickhouse-server-0 -c clickhouse --tail=200
kubectl -n lakehouse logs clickhouse-keeper-0 --tail=100
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse rollout status statefulset/clickhouse-server --timeout=10m
kubectl -n lakehouse port-forward pod/clickhouse-server-0 9363:9363
helm history clickhouse -n lakehouse
helm rollback clickhouse -n lakehouse
helm template clickhouse charts/clickhouse -f charts/clickhouse/values-prod.yaml | less
gcloud secrets versions access latest --secret lakehouse-dev-clickhouse-password --project "$PROJECT_ID"
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs drain <JOB_ID> --region="$REGION"
kubectl -n lakehouse patch pvc data-clickhouse-server-0 -p '{"spec":{"resources":{"requests":{"storage":"750Gi"}}}}'
```

### A.3 `clickhouse-client` 常用形式

```bash
# 在 Pod 内执行（写入账号）
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client \
  --user lakehouse --password "$CH_WRITER_PW" --query "SELECT version()"

# 多语句文件
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client \
  --user lakehouse --password "$CH_WRITER_PW" --multiquery < sql/clickhouse/001_init.sql

# 常用输出/参数
#   --format Vertical / PrettyCompact / JSONEachRow
#   --multiquery      执行分号分隔的多条语句
#   --print-profile-events   打印执行期 ProfileEvents
#   --send_logs_level=trace  打印查询执行日志（仅调试）
#   --query "..."     或 -q "..."
```

### A.4 SQL 速查（按主题）

```sql
-- 查看结构与环境
SHOW CREATE TABLE lakehouse.events_local;
DESCRIBE TABLE lakehouse.events_local;
SELECT * FROM system.macros;
SELECT cluster, shard_num, replica_num, host_name FROM system.clusters WHERE cluster='lakehouse';
SELECT name, value, description FROM system.settings WHERE name LIKE '%final%';

-- 写入（批量）
INSERT INTO lakehouse.events (event_id, event_type, ts, source, payload)
VALUES ('e-1', 'smoke', now64(3), 'cli', '{}');
INSERT INTO lakehouse.events FORMAT JSONEachRow;   -- 从 stdin 读取多行 JSON

-- 去重与最新状态
SELECT count() FROM lakehouse.events FINAL;
SELECT count() FROM lakehouse.events FINAL SETTINGS do_not_merge_across_partitions_select_final = 1;
SELECT event_id, argMax(payload, ingested_at) FROM lakehouse.events GROUP BY event_id;
OPTIMIZE TABLE training.events_lab FINAL;

-- 分区与 part 管理
SELECT table, partition, count() AS parts, sum(rows) AS rows FROM system.parts WHERE active GROUP BY table, partition;
ALTER TABLE training.events_lab DROP PARTITION '202601';
SELECT * FROM system.part_log WHERE event_time > now() - INTERVAL 1 HOUR;

-- 执行计划
EXPLAIN indexes = 1 SELECT count() FROM lakehouse.events_local WHERE event_type = 'purchase' AND ts >= now() - INTERVAL 1 DAY;
EXPLAIN ANALYZE SELECT country, count() FROM training.orders_local FINAL WHERE status = 'paid' GROUP BY country;
EXPLAIN PIPELINE SELECT count() FROM lakehouse.events;

-- 系统与监控
SELECT * FROM system.replicas;
SELECT * FROM system.replication_queue LIMIT 20;
SELECT * FROM system.merges;
SELECT * FROM system.mutations WHERE is_done = 0;
SELECT * FROM system.disks;
SELECT event_time, type, query_duration_ms, memory_usage, substring(query,1,100) FROM system.query_log WHERE event_time > now() - INTERVAL 1 HOUR ORDER BY query_duration_ms DESC LIMIT 10;
SYSTEM FLUSH LOGS;

-- 变更与删除
DELETE FROM training.events_lab WHERE event_id = 'e-1000';
ALTER TABLE training.events_lab DELETE WHERE event_id = 'e-1001';
ALTER TABLE training.events_lab UPDATE payload = '{}' WHERE event_id = 'e-1002';
```

### A.5 常见报错速查

| 报错关键词 | 常见原因 | 处置 |
| --- | --- | --- |
| `Too many parts` | 写入批量太小/太频繁、merge 跟不上 | 增大批量/降低分片键数量、等待或合并分区（5.2、8.3） |
| `READONLY` / `Cannot insert ... readonly` | 使用 reader 账号；或副本 `is_readonly=1`（Keeper 异常/无多数派） | 切换写入账号；按 8.2/8.8 处理复制/Keeper |
| `Authentication failed` | 密码不一致（Secret 未同步/未重启 Pod） | `make secrets` + `rollout restart`，核对环境变量（9.3） |
| `MEMORY_LIMIT_EXCEEDED` | 单查询超 `max_memory_usage` 或 Pod 内存 limit | 降查询范围、外部聚合溢写、MV、加内存（6.13） |
| `TIMEOUT_EXCEEDED` | 超过 `max_execution_time` / 分布式 DDL 等待超时 | 优化查询；DDL 超时查 `system.distributed_ddl_queue`（10.4） |
| `Unknown table` / DDL 只在部分节点生效 | 未用 `ON CLUSTER` 或 DDL 队列未完成 | 重发 `ON CLUSTER ... IF NOT EXISTS`，检查 `distributed_ddl_queue` |
| `Missing columns` / 复制冲突 | 副本间 schema 版本不一致（`columns_version`） | 等 ALTER 下发完成或手工执行 DDL，查 `system.replicas` |
| `Checksum doesn't match` / part 损坏 | 磁盘/文件系统问题或异常下线 | 查 `system.parts.parts_to_check` 与日志，必要时删除异常 PVC 从副本同步 |

---

## 附录 B 术语表

| 术语 | 英文 | 说明 |
| --- | --- | --- |
| 分片 | Shard | 数据的水平分区；不同 shard 存不同数据，协同完成查询 |
| 副本 | Replica | 同一 shard 内的数据拷贝，用于高可用与读扩展；由 Keeper 协调复制 |
| 表引擎 | Table Engine | 决定表的存储、合并与复制语义（如 MergeTree 家族、Distributed） |
| 本地表 | Local Table | 每个 shard 上真实存数据的表（本仓库 `events_local`） |
| 分布式表 | Distributed Table | 不存数据的路由/聚合入口（本仓库 `events`），按分片键分发写入与查询 |
| Part | Part | MergeTree 的不可变物理存储单元，一次 INSERT 每分区生成一个 |
| 分区 | Partition | 由 `PARTITION BY` 表达式划分的逻辑目录，是合并、删除与裁剪的基本单位 |
| Granule | Granule | 读取与索引的最小行组，默认 `index_granularity=8192` 行 |
| 稀疏主索引 | Sparse Primary Index | 每 granule 记录一个排序键的索引（`primary.idx`） |
| 标记文件 | Mark File（`.mrk2`） | 记录 granule 在列文件中的偏移，供按需读取与解压 |
| 合并 | Merge | 后台把多个 part 归并为一个更大 part 的过程，同时执行去重/聚合/TTL |
| 跳数索引 | Data Skipping Index | granule 级辅助索引（minmax/set/bloom_filter/ngrambf 等） |
| 物化视图 | Materialized View（MV） | 写入触发器 + 目标表；只处理后续 INSERT，不回填历史（除非手工） |
| 投影 | Projection | 表的隐藏副本（不同排序/预聚合），优化器自动选用 |
| TTL | Time To Live | 过期数据的删除/分层/聚合规则，在合并时执行 |
| Mutation | Mutation | 异步重写 part 的 `ALTER UPDATE/DELETE` 等操作 |
| 轻量删除 | Lightweight DELETE | 用 `_row_exists` 掩码标记删除的 `DELETE FROM`，延迟物理清理 |
| Keeper | ClickHouse Keeper | 基于 Raft 的协调服务（兼容 ZooKeeper 协议），存复制元数据与 DDL 队列 |
| Raft | Raft | 分布式一致性算法；多数派（quorum）决定可用性 |
| 宏 | Macros | 配置中的 `{shard}`/`{replica}` 占位符，本仓库由环境变量注入 |
| 无头服务 | Headless Service | `clusterIP: None` 的 Service，为每个 Pod 提供稳定 DNS |
| 内部负载均衡 | Internal LoadBalancer（ILB） | GKE 在 VPC 内部分配的 L4 LB，供 Dataflow 等 VPC 客户端访问 |
| 网络策略 | NetworkPolicy | Kubernetes Pod 级防火墙；本仓库限制 ClickHouse/Keeper 入站 |
| 工作负载身份 | Workload Identity | GKE 将 KSA 绑定为 GSA 的机制，避免静态密钥 |
| 工作负载监控 | PodMonitoring | GKE 托管 Prometheus 的自定义资源，声明抓取目标 |
| 干扰预算 | PodDisruptionBudget（PDB） | 限制自愿驱逐时最少可用 Pod 数 |
| 预写日志/复制日志 | Replication Log | Keeper 中记录复制操作（GET_PART、MERGE_PARTS 等）的共享日志 |
| 块去重 | Block Deduplication | Replicated 表基于 block_id 对相同 INSERT 块的幂等去重 |
| Analyzer | New Analyzer | 新版 SQL 解析/分析器，负责 Query Tree 级优化 |
| 并行副本 | Parallel Replicas | 单个查询并行利用同一 shard 多个副本进行扫描 |

---

## 附录 C 官方与延伸链接汇总

> 以下按主题列出课程中引用的官方文档与参考链接。ClickHouse 文档站已迁移到 `clickhouse.com/docs/...`（不带 `/en` 的路径为当前规范形式）；GKE/Kubernetes 链接为官方站点标准路径。

| 主题 | 链接 |
| --- | --- |
| 文档首页 / SQL 参考 | https://clickhouse.com/docs 、https://clickhouse.com/docs/sql-reference |
| 数据类型 | https://clickhouse.com/docs/sql-reference/data-types |
| 输入输出格式 | https://clickhouse.com/docs/sql-reference/formats |
| MergeTree 引擎 | https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree |
| 稀疏主索引指南 | https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes |
| ReplacingMergeTree | https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree |
| 使用 ReplacingMergeTree 指南 | https://clickhouse.com/docs/guides/replacing-merge-tree |
| Summing / Aggregating / Collapsing | https://clickhouse.com/docs/engines/table-engines/mergetree-family/summingmergetree 、https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree 、https://clickhouse.com/docs/engines/table-engines/mergetree-family/collapsingmergetree |
| 自定义分区键 | https://clickhouse.com/docs/engines/table-engines/mergetree-family/custom-partitioning-key |
| TTL | https://clickhouse.com/docs/sql-reference/statements/alter/ttl 、https://clickhouse.com/docs/guides/developer/ttl |
| Projections | https://clickhouse.com/docs/sql-reference/statements/alter/projection |
| Distributed 引擎 | https://clickhouse.com/docs/engines/table-engines/special/distributed |
| 数据复制 | https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication |
| ClickHouse Keeper | https://clickhouse.com/docs/guides/sre/keeper/clickhouse-keeper |
| 配置文件 | https://clickhouse.com/docs/operations/configuration-files |
| Server 设置 | https://clickhouse.com/docs/operations/server-configuration-parameters/settings |
| 会话设置 / 查询复杂度 | https://clickhouse.com/docs/operations/settings/settings 、https://clickhouse.com/docs/operations/settings/query-complexity |
| EXPLAIN | https://clickhouse.com/docs/sql-reference/statements/explain |
| 窗口函数 / 参数聚合（windowFunnel） | https://clickhouse.com/docs/sql-reference/window-functions 、https://clickhouse.com/docs/sql-reference/aggregate-functions/parametric-functions |
| 聚合函数参考 | https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqcombined 、https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqexact 、https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/argmax |
| 字典 | https://clickhouse.com/docs/sql-reference/dictionaries |
| 物化视图（CREATE VIEW） | https://clickhouse.com/docs/sql-reference/statements/create/view |
| 轻量删除 / ALTER 删除 / 分区操作 | https://clickhouse.com/docs/sql-reference/statements/delete 、https://clickhouse.com/docs/sql-reference/statements/alter/delete 、https://clickhouse.com/docs/sql-reference/statements/alter/partition |
| 系统表 | https://clickhouse.com/docs/operations/system-tables 、replicas / replication_queue / parts / merges / part_log / mutations / query_log / distributed_ddl_queue / distribution_queue / cluster 等子页 |
| cluster / clusterAllReplicas | https://clickhouse.com/docs/sql-reference/table-functions/cluster |
| 分布式 DDL | https://clickhouse.com/docs/sql-reference/distributed-ddl |
| 备份恢复 | https://clickhouse.com/docs/operations/backup |
| GCS 集成（S3 兼容 / HMAC） | https://clickhouse.com/docs/integrations/gcs |
| 访问控制 / RBAC | https://clickhouse.com/docs/operations/access-rights |
| Prometheus 集成 | https://clickhouse.com/docs/integrations/prometheus |
| Python（clickhouse-connect） | https://clickhouse.com/docs/integrations/python |
| JSON 数据类型 | https://clickhouse.com/docs/sql-reference/data-types/newjson |
| ClickHouse 博客（system tables 排障） | https://clickhouse.com/blog/clickhouse-debugging-issues-with-system-tables |
| Altinity 博客 | https://altinity.com/blog/ |
| GKE Internal LoadBalancer | https://cloud.google.com/kubernetes-engine/docs/how-to/internal-load-balancing |
| GKE Workload Identity | https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity |
| GKE 托管 Prometheus / PodMonitoring | https://cloud.google.com/stackdriver/docs/managed-prometheus/setup-managed |
| GKE NetworkPolicy | https://cloud.google.com/kubernetes-engine/docs/how-to/network-policy |
| Private Service Connect | https://cloud.google.com/vpc/docs/private-service-connect |
| Kubernetes StatefulSet | https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/ |
| Kubernetes PodDisruptionBudget | https://kubernetes.io/docs/tasks/run-application/configure-pdb/ |
| 仓库内文档 | [`README.md`](../../../README.md)、[`docs/operations.md`](../../operations.md)、[`docs/security.md`](../../security.md) |

> 链接核对说明：ClickHouse 文档链接已尽量按当前规范路径核对；GKE / Kubernetes 链接为官方标准文档路径，如遇站点改版请以 cloud.google.com 与 kubernetes.io 站内搜索为准。

---

> **课程结束语**：ClickHouse 的高性能来自简单而严格的设计约束——列存、稀疏索引、不可变 part 与后台合并、追加写入与显式去重。掌握这些约束，再结合本仓库的 Keeper + ReplicatedMergeTree on GKE 架构，你就能在延迟、成本与正确性之间做出有依据的工程决策。继续练习的方式：把第 11 章的结业项目在自己的环境中跑通，并用 `system.query_log`、`system.parts`、`system.replicas` 与 9363 指标持续验证你的假设。





