# ADR-008：Cloud Workflows + Scheduler 编排批处理

- 状态：Accepted
- 日期：2026-12
- 关联：[02-technology-selection.md](../02-technology-selection.md) §3.8、[infra/orchestration.tf](../../../infra/orchestration.tf)

## 背景

需要定时触发（每日 bronze→silver、每周 Iceberg 维护）与手动触发（回刷 Gold、临时补数），并等待 Dataproc Serverless batch 完成、捕获失败。团队规模小，不希望为少量批处理作业维护 Airflow/Composer 常驻环境。

## 决策

- 一个通用的 Cloud Workflows 工作流 `lakehouse-<env>-spark-batch`（`infra/workflows/submit_batch.yaml`）：
  - 调用 `googleapis.dataproc.v1.projects.locations.batches.create` 提交 `pysparkBatch`；
  - `runtimeConfig` 注入 runtime 版本与 Iceberg 属性；
  - `environmentConfig.execution.serviceAccount` 指定 `lakehouse-batch`；
  - 每 30 秒轮询 `operations.get`，直到 `done`；有 error 则失败抛出，成功返回操作名。
- Cloud Scheduler 两个 UTC 任务：
  - `daily-batch`：`15 2 * * *`；
  - `iceberg-maintenance`：`0 3 * * 0`；
  - 通过 HTTP POST 调用 Workflow Executions API，`body = base64encode(jsonencode({argument = jsonencode(...)}))`，OAuth 身份 `lakehouse-scheduler`；重试 1 次，最大 300s，退避 30–120s。
- 手动触发复用同一工作流：`make batch-run`、`make maintenance-run`、`make gold-run` 用 `gcloud workflows run --data=...` 传入不同的脚本 URI、参数与属性。
- 工作流运行身份 `lakehouse-orchestrator`：只能 `dataproc.editor`、读桶脚本、impersonate `lakehouse-batch`。

## 候选方案与权衡

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| Cloud Workflows + Scheduler | 托管、按调用计费、重试/OAuth/审计内置、一个 YAML 复用所有批作业 | DAG 表达与依赖管理有限；无内置回填 UI | **采用** |
| Cloud Composer（Airflow） | 最强 DAG/调度/回填/生态 | 常驻环境费用高、升级与运维复杂 | 不选 |
| Dataproc Workflow Templates | 与 Dataproc 深度集成 | 仅编排 Dataproc、跨步骤扩展弱 | 备选 |
| 自建 Airflow on GKE | 完全可控 | 需运维 scheduler/webserver/worker/DB 与升级补丁 | 不选 |
| Cloud Run Jobs + 自定义调度 | 弹性 | 需自己实现提交/轮询/状态与失败处理 | 不选 |

## 结果

### 正面

- 零常驻编排集群；一个工作流承载 bronze→silver、维护、Gold 三种作业，参数化清晰。
- 权限链清晰（Scheduler → Workflows → Dataproc SA），无静态密码；执行有审计记录。
- 手动 `gcloud workflows run` 便于回刷与排障，行为与定时任务一致。

### 代价与风险 / 缓解

- 复杂 DAG/依赖/回填能力弱：随着作业增多，需要拆分领域工作流或引入 Composer（触发条件见下）。
- 轮询间隔 30s 带来少量完成检测延迟；对分钟级 Spark 作业可忽略。
- YAML 语法错误/入参错误只在执行时发现：Terraform `file()` 引用与 CI 校验、`terraform validate` 保证结构，参数错误由测试/文档约束。

## 重评触发条件

- 批处理作业数量与依赖复杂度上升到数十~数百个、需要统一回填与 SLA 管理 → 评估 Composer/Airflow；
- 需要跨系统复杂分支、人工审批、事件驱动编排 → 评估更丰富的工作流/编排引擎；
- 团队已有托管 Airflow 平台可复用。

## 相关文件

- [infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)
- [infra/orchestration.tf](../../../infra/orchestration.tf)
- [Makefile](../../../Makefile)（`batch-run`、`maintenance-run`、`gold-run`）
