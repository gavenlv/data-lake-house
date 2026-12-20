# 04 可靠性、可扩展性与成本设计

本文档量化回答三个问题：系统“有多可靠、如何失效与恢复”（SLO/FMEA/RTO/RPO/演练）、“如何扩展到更大规模”（容量模型与扩展杠杆）、“钱花在哪里、如何降本”（成本模型与优化）。

## 1. SLO / SLI 与错误预算

| 领域 | SLI（指标） | SLO 目标 | 度量方式 | 告警/处置 |
| --- | --- | --- | --- | --- |
| 实时数据新鲜度 | 事件 `ts` 到在 ClickHouse 可查的延迟（P95 / 长尾） | P95 ≤ 15s；长尾 ≤ 120s | `SELECT dateDiff('second', max(ts), now64(3)) FROM lakehouse.events`（有流量时）；Dataflow System Lag | 订阅积压告警（`infra/monitoring.tf`，>10000 持续 5 分钟）；新鲜度告警为建议扩展 |
| 实时链路可用性 | 看板查询成功率 | ≥ 99.9%（月度） | ClickHouse 查询错误率、`FailedSelectQuery`、接口可用性 | GMP 指标 + 负载均衡/ Pod 健康；生产 2×2 副本 + PDB |
| 实时写入正确性 | 写入失败率 | `< 0.1%` | Dataflow worker 日志、ClickHouse `FailedInsertQuery` | 告警/排查；DLQ 非空立即告警 |
| 数据不丢 | 进入 deadletter 或 DLQ 的消息处置率 | 100% 可追溯/可回放 | DLQ 订阅 `num_undelivered_messages > 0` 告警（`dlq_backlog`）；GCS deadletter 文件 | 告警 → Playbook（`docs/operations.md` §7.1） |
| 批处理时效 | 每日 bronze→silver 在 02:15 UTC 调度后完成时间 | 05:00 UTC 前（SLO 可调） | Workflow 执行状态/时长、Dataproc batch 状态 | 失败重试 1 次；连续失败人工介入；`docs/operations.md` §7 |
| Gold 时效与正确性 | 每日 Gold 在约定时间前完成且无空输入放行 | 完成率 100%；空输入默认失败 | Workflow 状态、作业日志 `rows_for_date`、读回校验 | 失败失败即暴露；回刷幂等 |
| 系统可用性（离线） | 批处理成功率 | ≥ 99%（月度） | Workflow 执行审计 | 失败重跑（幂等） |
| 成本可控 | 月度支出与预算偏差 | 偏差 ≤ 阈值（按组织） | Billing 导出/预算告警（建议配置） | 按 §5 成本杠杆调整 |

**错误预算使用原则**：当实时新鲜度/可用性预算消耗过快，优先冻结非必要变更、回滚近期改动并排查 Dataflow/ClickHouse 瓶颈；错误预算不是放松正确性门禁的理由（空输入门禁、幂等 MERGE、只读账号校验始终保留）。

## 2. 可靠性设计

### 2.1 可靠性原则

1. **不把可用性押在单一组件**：生产 ClickHouse 同 shard 2 副本 + 3 Keeper + PDB；上游消息可保留 7 天；bronze 落盘后离线链路独立于实时链路。
2. **可重建优先于强一致**：实时服务层是派生数据；任何 ClickHouse 数据损坏都可通过 bronze 重放恢复（RPO=0 对原始数据，RTO 取决于重放速度）。
3. **幂等让重试变安全**：所有写入路径允许至少一次重复，靠版本/键收敛，避免脆弱的分布式事务。
4. **失败隔离**：坏消息进 deadletter 不阻塞主链路；DLQ 与主订阅分离；通用节点池与 ClickHouse 专用节点池隔离；环境通过前缀/项目隔离。
5. **可观测以发现为第一目标**：DLQ 非空、积压超阈值、ClickHouse 复制延迟/parts/写入失败均有指标可查，关键告警已由 Terraform 声明。

### 2.2 主要故障模式与影响分析（FMEA）

| # | 故障/威胁 | 检测 | 影响 | 缓解设计 | 恢复动作 |
| --- | --- | --- | --- | --- | --- |
| 1 | 上游发送畸形/超长事件 | deadletter 文件、DLQ 告警 | 个别事件不可用 | ParseFn 校验 + 侧输出隔离；长度上限 1MB | 查日志修上游；修正后回放 |
| 2 | Pub/Sub 积压（worker 不足/下游慢） | `num_undelivered_messages` 告警（>10000 持续 5 分钟） | 新鲜度超 SLO | Dataflow 自动扩缩（上限可调）；ClickHouse 批量写入；流控 BLOCK 背压 | 提高 `STREAM_MAX_WORKERS`、检查 ClickHouse、必要时 drain/重提 |
| 3 | Dataflow 作业失败或卡住 | `gcloud dataflow jobs list`、System Lag、告警 | 实时链路中断，消息积压 | 发布过程用 `--update` 原地升级；Pub/Sub 保留 7 天；bronze 已落盘部分不受影响 | 修复后重提/更新；积压自动消化；必要时从 bronze 回灌 |
| 4 | ClickHouse 单 Pod/节点故障 | Pod 状态、`system.replicas.is_readonly/queue_size`、查询错误 | 该 shard 一个副本不可用；容量下降 | 生产 2×2 副本、Keeper 3、PDB `minAvailable: 2`、节点池非 Spot、滚动升级 `maxUnavailable: 0` | K8s 自愈重建；副本追赶；持续不可用则按 Runbook 驱逐/扩容 |
| 5 | ClickHouse 写入认证失败（密钥轮换错误顺序） | 写入错误日志、`FailedInsertQuery`、积压 | 消息重试可能耗尽进 DLQ | 运维手册定义正确顺序（先 drain → 加版本 → secrets → 重启 CH → 重新 deploy）；DLQ 保留 7 天可回放 | 按正确顺序恢复；回放 DLQ |
| 6 | ClickHouse parts 过多/合并跟不上 | `system.parts`、`ClickHouseAsyncMetrics_MaxPartCountForPartition` | 写入降速、查询变慢 | 4s 窗口 + 2s/5000 行攒批降低 insert 次数；数量上限监控；`optimize`/调参 Runbook | 降低写入并发/调批次、合并分区、扩容 shard |
| 7 | 批处理失败（依赖下载/代码 bug/REST 不兼容） | Workflow FAILED、Dataproc 日志 | silver/gold 滞后，不影响实时 | 重试一次；作业幂等可重跑；`lookback` 容忍重叠 | 修复后 `make batch-run` / `gold-run`；必要时回刷 |
| 8 | Bronze 文件迟到/窗口未落盘 | 数据量异常、Gold 空输入失败 | Gold 暂时无数据 | 60s 固定窗口；lookback 24h；空输入默认失败而非静默成功 | 等待窗口关闭后重跑；`make gold-run` 回刷 |
| 9 | 小文件/快照膨胀 | Iceberg 文件数、维护日志、存储趋势 | 查询变慢、元数据与存储成本上升 | 每周 `rewrite_data_files`（128MB）+ `expire_snapshots`（7 天/至少 5 个） | 手动 `make maintenance-run`；必要时缩短调度间隔 |
| 10 | GCS 误删/误覆盖 | GCS 审计日志、数据缺失 | 数据不可读 | 桶版本化 + 保留最近 3 个非当前版本；`force_destroy=false`；PAP enforced | 从对象版本恢复；从上游重放 |
| 11 | 跨 shard 状态重复/统计偏差 | 对账异常、`verify` 使用 `uniqExact` | 多 shard 时个别状态计数偏差 | 文档显式记录边界；查询规范用 `uniqExact`/聚合 | 方案：分片键与业务键对齐（DDL 变更 + 重分布） |
| 12 | 镜像/依赖 CVE | CI `pip-audit`、Artifact Analysis、镜像检查 | 安全暴露 | 托管优先、最小依赖、digest 固定、CI 门禁、可选 Binary Authorization | 升级依赖/镜像并回归；紧急时回滚上一 digest |
| 13 | 凭证泄露（clickhouse 密码） | Secret 访问审计、异常登录 | 未授权写入/读取 | Secret Manager 管理、不进 Git/Terraform state、读写账号分离、可轮换、NetworkPolicy 限内网 | 轮换密码并重启相关组件；审计访问 |

### 2.3 备份、恢复与灾难恢复（RTO/RPO）

| 数据/组件 | 备份/副本机制 | RPO | RTO（估算） | 恢复步骤 |
| --- | --- | --- | --- | --- |
| Bronze（GCS） | 多副本持久化 + 对象版本化（保留最近 3 个归档版本） | ≈ 0（写入成功即持久） | 分钟级（读回版本） | 从对象版本恢复/重跑上游 |
| Silver / Gold（Iceberg） | GCS 多副本 + Iceberg 快照（7 天/至少 5 个） | ≈ 0（已提交快照） | 分钟到小时（重跑/快照回滚） | 时间旅行回滚或重跑 `batch-run`/`gold-run` |
| ClickHouse 数据 | 生产副本（shard 内 2 副本） | 秒级（复制延迟，监控 `absolute_delay`） | 分钟级（副本切换/Pod 重建） | K8s 自愈；必要时从 bronze 回灌（时间取决于数据量） |
| ClickHouse 元数据（表结构） | 代码仓库 DDL（`sql/`、`examples/`） | 0（Git 版本化） | 分钟级 | 重新执行 `make ddl` / `make e2e-schema` |
| GKE 工作负载配置 | Helm values + Git；Terraform 管理集群 | 0（Git） | 分钟~十分钟 | `helm upgrade --install`、`terraform apply` |
| 基础设施定义 | Git + Terraform state（需配置远端加密 state bucket） | 0（Git） | 重建数十分钟（集群创建约 10–15 分钟） | 新环境重新 apply + bootstrap + helm + ddl + stream-deploy |
| 密钥 | Secret Manager 多版本（auto replication） | 0 | 分钟级（新版本） | 轮换生成新版本并重启消费端 |

**DR 策略（当前 vs 演进）**：
- **当前（单区域）**：数据桶与计算同区域；GCS 自动多副本容灾；ClickHouse 靠集群副本与可重建性；生产建议开启 bucket 双区域（`dual-region`/`multi-region`）与 GKE 控制面/节点池跨 zone 规划前先评估成本（当前 zonal 以成本优先）。
- **演进（跨区域 DR）**：定期导出/复制 Iceberg 与 bronze 到备区（GCS Transfer Service），备区预置 Terraform 环境；ClickHouse 可在备区从 bronze 重建或使用跨区副本；定义 RTO/RPO 目标（例如 RTO ≤ 4h、RPO ≤ 15min）并定期演练。
- **离线重放能力是最大恢复底气**：只要 bronze 在，silver/gold/ClickHouse 全部可重建；建议对“重建 ClickHouse 最近 24 小时”设定演练目标并记录实际耗时。

### 2.4 发布与变更可靠性

```mermaid
flowchart LR
    A["代码/配置变更"] --> B["CI: 单测 + pip-audit + terraform validate + helm lint/template + check-images"]
    B --> C{"变更类型"}
    C -->|"流式作业兼容变更"| D["make stream-update --update 原地更新"]
    C -->|"不兼容结构/密钥切换"| E["drain 旧作业 → 重新 make stream-deploy"]
    C -->|"批处理代码"| F["make publish-batch / publish-example → 幂等重跑验证"]
    C -->|"ClickHouse 配置/镜像"| G["Helm upgrade（滚动/PDB）→ 验证副本/查询"]
    C -->|"基础设施"| H["terraform plan 审阅 → apply（维护窗）"]
    D --> I["观察指标/日志"]
    E --> I
    F --> I
    G --> I
    H --> I
    I --> J{"异常?"}
    J -->|"是"| K["回滚（上一镜像 digest / 重新 deploy / workflow 重跑）"]
    J -->|"否"| L["完成并更新变更记录"]
```

- **回滚**：ClickHouse 镜像固定 digest 可回退；流式作业保留上一版本代码可重提；批处理代码在 GCS 保留上一版（建议发布时备份带版本文件名）；Terraform 变更通过 Git 回退后 plan/apply。
- **变更窗口**：GKE 节点自动升级仅在每日维护窗 `18:00 UTC`（可配）；生产避开业务高峰；Scheduler/批处理调度在低峰（02:15 / 周日 03:00 UTC）。

## 3. 容量模型与扩展性

### 3.1 容量估算公式与示例

> 以下为**基于假设的估算示例**，用于建立量级直觉与规划方法；实际以监控（GCS 字节数、ClickHouse `system.parts`、Dataflow worker/积压、Dataproc 时长）校准。

**示例假设**（跨境电商中大型场景）：
- 平均事件速率 300 events/s，峰值 1,500 events/s；订单生命周期平均 3.1 事件/单 → 峰值约 480 单/s；日事件量约 2,590 万。
- 事件 JSON 原始大小约 500B；bronze Parquet Zstd 压缩后约 150–250B/事件（含 schema/元数据）。
- ClickHouse 平均行压缩后磁盘占用（含 payload、索引、LowCardinality 字典，含合并前余量）约 100–130B/行。

| 资源 | 计算公式 | 示例结果 | 规划结论 |
| --- | --- | --- | --- |
| 日事件量 | `sustained_events_per_s × 86,400` | 300 × 86,400 ≈ 2,590 万/日 | — |
| Bronze 日增 | `events_per_day × compressed_bytes_per_event` | 2,590 万 × 200B ≈ 5.2 GB/日 | 30 天 ≈ 156 GB；90 天 ≈ 468 GB；一年 ≈ 1.9 TB（冷层更低单价） |
| Silver 日增（含 MERGE 重写临时开销） | 约等于 bronze 日增 ×（1.2～2 倍快照/重写系数） | ≈ 6–10 GB/日 | 维护合并后文件稳定；长期与 bronze 同量级 |
| ClickHouse events 90 天逻辑大小 | `events_per_day × 90 × bytes_per_row` | 2,590 万 × 90 × 120B ≈ 280 GB | 2 shard × 2 replica：单 Pod 约 `280 GB × (2/2) × 1.5 安全系数 = 210 GB`，`500Gi` PVC 约 2.4× 余量 |
| ClickHouse 写入批次频率 | 64 个分组键 ÷ max_buffering（2s）≈ 32 批/s（峰值活跃键） | 每批平均几十～数千行（5000 上限） | 避免每秒上千次小 insert 造成 Too many parts |
| Dataflow worker | 按单 worker 吞吐估算（需实测，简单解析/双写通常 1k–5k events/s/worker） | 峰值 1,500 / 假设 2,000 ≈ 1–2 workers | 默认 `STREAM_MAX_WORKERS=2`、`n1-standard-2` 可覆盖示例；压测校准 |
| 每日批处理扫描量 | `bronze 日增 × lookback 窗口天数比例`（24h 窗口≈1 日量；48h≈2 日） | 读 5–10GB Parquet，去重 MERGE 到 silver | Dataproc Serverless 分钟级完成；大日期回刷按分区/日期拆批 |
| Gold 日数据量 | `天数 × 国家数 × 渠道数` 行 | 每天几行～几十行/天 | 几乎无存储成本；可长期保留 |
| GCS 请求与小文件 | bronze 文件数 ≈ `天数 × 1440`（60s 窗口，num_shards=1） | 一日约 1,440 文件 | 小文件在 silver 侧通过 MERGE 与维护合并到 128MB，避免长期爆炸 |

**线性/非线性扩展预警阈值**：
- 若平均速率升到 1,000 events/s，ClickHouse 90 天单 Pod 估算约 700 GB > 500Gi → 先评估提高压缩/TTL、加入预聚合物化视图/Projection，或以 4 shard × 2 replica + 更大 PVC；同时评估 Dataflow worker 与 Pub/Sub 分片键数量（64 键下的批次频率）。
- parts 压力与分区数：月份分区 + 多书写者并发 insert 是主要来源，需监控 `system.parts`（每分区 parts 持续 >300 需治理）与 `MaxPartCountForPartition`。
- Iceberg 小文件：若流式文件数超过维护能力，缩短维护间隔、调整 `min-input-files`/目标大小或调大 bronze 窗口。

### 3.2 扩展杠杆（按瓶颈位置）

| 瓶颈 | 一级手段（不改架构） | 二级手段（参数/拓扑） | 三级手段（架构演进） |
| --- | --- | --- | --- |
| ClickHouse 查询慢 | 查询带时间条件、避免大范围 `FINAL`、用预聚合/Projection | 提高副本读扩展、加内存/CPU、调 `index_granularity`/主键排序 | 加 shard、评估 StarRocks/Doris/BigQuery 混合 |
| ClickHouse 写入慢/parts 多 | 增大 `batch_size`/缓冲时间、降低 insert 并发 | 增加 shard、优化表分区/TTL、异步分布式写入（权衡即时可查） | 引入 Kafka/ClickHouse Sink 或独立写入网关 |
| ClickHouse 存储满 | TTL 清理、检查副本/合并临时空间、调分区裁剪 | 扩 PVC（CSI 在线扩容后同步 values）、扩节点池、加 shard | 冷数据分层/对象存储表引擎；缩短 TTL 只留聚合层 |
| Dataflow 延迟/积压 | 提高 `STREAM_MAX_WORKERS`、worker 机型/磁盘 | 调窗口/批次参数、优化解析逻辑、减少每事件外部调用 | 拆分多个订阅/管道、评估 Flink |
| Pub/Sub 吞吐/成本 | 批量发布、减少消息数（合并）、监控积压 | ordering key 基数治理、按类型拆订阅 | 评估 Kafka（长期保留/多消费组） |
| 批处理慢/贵 | 调整 `--lookback-hours`、分区/过滤、资源参数 | 按日期分片并行、维护小文件减少扫描 | Dataproc 集群/BigQuery 转换/增量物化 |
| GCS 成本 | 生命周期分层、清理 temp/deadletter、小文件治理 | 压缩/编码调整、请求合并 | 存储类型重构、跨云评估 |
| 元数据/catalog | 定期维护、控制快照与文件数 | 表分区/命名空间规划 | 评估自建/多 catalog（Nessie） |

## 4. 成本模型

### 4.1 成本构成与驱动因素

| 成本项 | 计费驱动 | 开发环境（默认） | 生产环境（2×2 ClickHouse） | 优化杠杆 |
| --- | --- | --- | --- | --- |
| GKE 集群管理费 | 集群小时数（zonal 计费） | 1 集群 | 1 集群（可由 regional vs zonal 选择节省） | 非生产按需启停/定时缩容（需额外脚本） |
| 通用节点池 | 节点小时数（Spot 折扣） | 1–3 × e2-standard-2 Spot | 按需 | Spot、合理 max、避免常驻大节点 |
| ClickHouse 节点池 | 非 Spot 节点小时数 | 1–3 × n2-standard-4 | 满足 7 Pods（4 server + 3 keeper）与反亲和所需节点数 | 合理 requests/节点数、按窗口自动调整节点池 min（扩展） |
| ClickHouse PVC | `premium-rwo` GB·月 | 1×100Gi + 10Gi | 4×500Gi + 3×20Gi | 存储类/容量规划、TTL、压缩、Provisioned IOPS 评估 |
| Internal LB | ILB 小时数 | 1 | 1 | 若仅集群内查询可改 ClusterIP（放弃 Dataflow 直连） |
| Dataflow | worker vCPU/内存/磁盘 × 持续时间（秒级计费） | streaming 默认常驻 2 workers（`n1-standard-2`，30GB） | 按峰值与持续量 | 调 `STREAM_MAX_WORKERS`、机型、窗口/批次；非生产不跑流式或低配 |
| Pub/Sub | 消息数/字节 + 保留存储 | 低量 | 随事件量线性 | 批量/合并、清理未用订阅、DLQ 生命周期、消息大小控制 |
| Dataproc Serverless | batch 资源 × 时长 | 每次批处理按量 | 随数据量与 lookback | 减少扫描量（lookback、分区）、小文件治理、资源调优、按需调度 |
| GCS | 存储 GB·月（按存储类）+ 操作请求 + 取回费 | 小 | 随 bronze/silver/gold 增长 | 生命周期降冷（已配）、版本数控制、Parquet 压缩与小文件治理 |
| BigLake Metastore / catalog | 元数据请求/存储（按 GCP 计费规则） | 低 | 低 | 控制小文件与快照数量、合并元数据操作 |
| Artifact Registry | 镜像存储 GB·月 + 网络 | 低 | 低 | 镜像清理策略、最小基础镜像、固定 digest 避免多标签堆积 |
| Cloud Monitoring / Logging | 指标/日志摄入量 | 低 | 中（取决于日志量） | 日志采样/过滤/保留策略、控制高基数指标 |
| 网络出口 | 跨区/公网出口 | 近零 | 若有跨区/外网访问需关注 | 同区域部署、私有访问、避免跨区数据搬运 |

> 单价以 GCP 官方定价与组织折扣为准；本表不写死单价，避免随地区/合同失真。做预算时用“监控得到的实际用量 × 当期单价”季度复核。

### 4.2 成本结构示例（月度，量级示意）

假设：示例规模（平均 300 events/s）、`asia-east1`、生产 2 shard × 2 replica + 3 Keeper（约 4–5 台 n2-standard-4 节点）、GCS 首年约 2–3 TB（含冷层折算）、Dataflow 2 workers、每日 1–2 次 Dataproc 短作业、1 个 zonal GKE 集群 + ILB。**下面的“占比判断”用于指导优化优先级，不是报价**：

```mermaid
pie title 示例规模月度成本大致占比（示意，非报价）
    "ClickHouse 节点与 PVC（常驻）" : 42
    "GKE 集群管理费与通用节点" : 14
    "Dataflow 流式 worker" : 16
    "GCS 存储与请求" : 12
    "Dataproc / Workflows / 调度" : 4
    "Pub/Sub" : 4
    "监控 / 日志 / 镜像 / 其他" : 8
```

**结论性判断**：
1. **常驻基础资源（ClickHouse 节点 + PVC + GKE 管理费）通常是最大头**，因此选择非 Spot 的 ClickHouse 节点必须配合合理的 PVC/副本规划与 TTL，避免为峰值过度预留。
2. **流式处理是第二大头且随流量/worker 数增长**，因此窗口/批次、worker 上限与压测校准比“默认开大”更重要。
3. **GCS 存储增长虽线性但单价低**，生命周期降冷、版本控制与小文件治理能长期节省；真正的风险是高频小文件带来的请求费用与 Iceberg 元数据成本。
4. **开发环境可压到很低**：单副本 ClickHouse、1 节点 Keeper、Spot 通用节点、按需停止流式作业（消息保留 7 天，或直接不部署流式仅跑批处理体验 Iceberg/Gold）。

### 4.3 降本清单（按优先级）

| 优先级 | 措施 | 节省点 | 风险/代价 | 状态 |
| --- | --- | --- | --- | --- |
| 高 | bronze 生命周期：30 天 Nearline、90 天 Coldline | GCS 存储 | 冷数据取回有最低时长/费用，回放成本上升 | 已实现（`infra/storage.tf`） |
| 高 | 通用节点池使用 Spot | 通用节点费用 | Spot 可被回收，仅用于非核心工作负载 | 已实现（默认） |
| 高 | ClickHouse TTL 90 天 + 定期维护小文件/快照 | PVC 与元数据成本 | 超 90 天查询走湖 | 已实现（DDL/维护作业） |
| 高 | 流式 worker 上限与机型可调 | Dataflow 费用 | 需压测确定上限，过低导致积压 | 已参数化（`STREAM_MAX_WORKERS` 等） |
| 中 | 关闭开发环境非必需组件（如不跑流式、仅 Desired 0 副本需要额外脚本） | Dataflow/节点费用 | 开发便利性 | 扩展项 |
| 中 | 批处理 lookback/分区裁剪、按日期拆批 | Dataproc 扫描资源 | 回刷时间变长 | 已参数化（`batch_lookback_hours`） |
| 中 | 日志保留/采样与指标基数治理 | Monitoring/Logging | 排障信息减少 | 建议配置 |
| 中 | 镜像最小化与仓库清理策略 | Artifact Registry | 镜像历史减少 | 建议配置 |
| 低 | 存储类评估（标准 vs 高 IO）与节点机型 rightsizing | 持久磁盘/计算 | 需持续监控利用率 | 按监控季度复核 |

## 5. 可扩展性演进路线

```mermaid
flowchart LR
    P0["阶段 0 当前脚手架<br/>单区域 · 1 环境<br/>dev 单副本 / prod 2x2<br/>日增千万级事件"] --> P1["阶段 1 规模化<br/>ClickHouse 加 shard/节点<br/>Dataflow 调 worker 与分桶<br/>批处理按日并行"]
    P1 --> P2["阶段 2 多环境/多租户<br/>独立项目 + IAM Conditions<br/>前缀级权限 + 预算告警"]
    P2 --> P3["阶段 3 可靠性提升<br/>跨区域备份/DR 演练<br/>ClickHouse 备份/快照策略<br/>自动扩缩与告警补齐"]
    P3 --> P4["阶段 4 平台化<br/>GitOps/Operator/Airflow<br/>数据契约注册表<br/>多币种/实时 JOIN 等业务演进"]
```

各阶段触发点（何时进入下一阶段）：
- **进入阶段 1**：ClickHouse 单 Pod 数据/IO 接近 70% 容量、parts 告警频发、Dataflow 积压持续 > 阈值、批处理超过 SLO 完成时间。
- **进入阶段 2**：出现第二个业务域/团队共享平台，或合规要求项目级隔离、成本分账。
- **进入阶段 3**：业务对 RTO/RPO 提出跨区域/备份要求；当前重建 ClickHouse 的实测 RTO 超出可接受范围。
- **进入阶段 4**：作业数量/依赖复杂化、ClickHouse 运维人力上升、需要自动扩缩/rebalance 或复杂回填编排。

每个阶段的方案与重评依据见 [02-technology-selection.md](02-technology-selection.md) §5 与 [adr/](adr/README.md)。
