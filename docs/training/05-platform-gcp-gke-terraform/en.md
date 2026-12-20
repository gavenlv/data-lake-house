# Course 05: GCP Platform Engineering in Practice — Networking, GKE, Kubernetes, IAM, Storage, Supply Chain & FinOps

> Repository: `data-lake-house` · Level: beginner → expert · Format: chapters + Mermaid diagrams + repository code walkthroughs + runnable labs
> Prerequisites: Linux / containers / Kubernetes basics, GCP fundamentals (projects, regions, zones) · Suggested effort: 16–24 hours including labs
> Companion docs: [Operations Runbook](../../operations.md) · [Security & CVE Governance](../../security.md) · [Repository README](../../../README.md)

This course focuses on one thing: **the GCP platform engineering layer of the `data-lake-house` repository** — Terraform infrastructure, VPC and GKE networking, Kubernetes workloads and the hardened Helm chart, IAM / Workload Identity / Secret Manager, GCS storage, Artifact Registry and supply-chain controls, Cloud Monitoring / Logging observability, cost governance, and the Workflows + Scheduler orchestration layer. Pipeline business logic (Beam / PySpark / Iceberg) belongs to other courses; it is referenced here only to explain how the platform carries it.

---

## How to Use This Course

| Chapter | Topic | Repository files | Expected outcome |
| --- | --- | --- | --- |
| 1 | Platform overview & production architecture | `README.md`, `infra/*.tf` | Draw the end-to-end architecture and explain every path |
| 2 | Terraform engineering | [versions.tf](../../../infra/versions.tf), [main.tf](../../../infra/main.tf), [outputs.tf](../../../infra/outputs.tf) | Review and safely run plan/apply |
| 3 | GCP networking & GKE production architecture | [network.tf](../../../infra/network.tf), [gke.tf](../../../infra/gke.tf) | Explain address planning, NAT, private control plane, node pools |
| 4 | Kubernetes workloads & Helm | `charts/clickhouse/**` | Read the hardened chart line by line and roll it back |
| 5 | IAM, Workload Identity, Secret Manager | [iam.tf](../../../infra/iam.tf), [storage.tf](../../../infra/storage.tf), [bootstrap.sh](../../../scripts/bootstrap.sh) | Review least privilege for the 6 SAs and rotate secrets |
| 6 | GCS lakehouse storage | [storage.tf](../../../infra/storage.tf) | Design prefix layout, lifecycle, recovery |
| 7 | Observability & SRE | [monitoring.tf](../../../infra/monitoring.tf) | Write log queries, design SLIs/SLOs |
| 8 | Artifact Registry & supply-chain security | [pin-images.py](../../../scripts/pin-images.py), [check-images.py](../../../scripts/check-images.py), [ci.yml](../../../.github/workflows/ci.yml) | Run the image gates and the full CI chain |
| 9 | Cost & FinOps | `Makefile`, `docs/operations.md` §8 | Estimate cost and make cost decisions |
| 10 | Workflows & Scheduler | [orchestration.tf](../../../infra/orchestration.tf), [submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) | Read and troubleshoot the orchestration chain |
| 11 | Expert topics | Whole repo | Review platform evolution proposals |
| 12–16 | Labs / self-check / cheat sheet / glossary / links | — | Hands-on validation and self-assessment |

**Environment conventions**: run all commands from the repository root in Bash (Linux, macOS, WSL, or Cloud Shell). Export the same variables as the [README quick start](../../../README.md):

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET=$PROJECT_ID-lakehouse-$ENVIRONMENT
export REPO=${REGION}-docker.pkg.dev/${PROJECT_ID}/lakehouse
```

> Labs create real GCP resources and incur charges. Use a personal test project and clean up with Lab 9 of Chapter 12 when you are done.

**Terminology**: GSA = Google service account (`xxx@project.iam.gserviceaccount.com`); KSA = Kubernetes ServiceAccount; WI = Workload Identity; ILB = Internal LoadBalancer; PGA = Private Google Access; UBLA = Uniform Bucket-Level Access; DLQ = dead-letter queue; GMP = Google Cloud Managed Service for Prometheus.

---

## Chapter 1: Platform Overview & Production Architecture

### 1.1 From Requirements to Platform Boundaries

The repository's guiding decision is "**managed first, minimal self-hosted surface**" ([docs/security.md](../../security.md) §1). The platform layer splits as follows:

| Capability | Managed service | Where it is defined | Self-hosted part |
| --- | --- | --- | --- |
| Event ingestion | Pub/Sub (DLQ topic + subscriptions) | [pubsub.tf](../../../infra/pubsub.tf) | none |
| Stream processing | Dataflow (Apache Beam) | [Makefile](../../../Makefile) `STREAM_ARGS` | none |
| Lake storage | GCS + BigLake Metastore (Iceberg REST Catalog) | [storage.tf](../../../infra/storage.tf), [bootstrap.sh](../../../scripts/bootstrap.sh) | none |
| Real-time serving layer | GKE Standard (ClickHouse + Keeper) | [gke.tf](../../../infra/gke.tf), `charts/clickhouse` | ClickHouse custom chart |
| Batch processing | Dataproc Serverless (PySpark) | [orchestration.tf](../../../infra/orchestration.tf) | none |
| Orchestration | Cloud Workflows + Cloud Scheduler | [orchestration.tf](../../../infra/orchestration.tf) | none |
| Networking | VPC, subnet, Cloud Router/NAT, ILB | [network.tf](../../../infra/network.tf), `server.yaml` | none |
| Identity & secrets | IAM, Workload Identity, Secret Manager | [iam.tf](../../../infra/iam.tf) | none |
| Image registry & scanning | Artifact Registry + Artifact Analysis | [storage.tf](../../../infra/storage.tf) | none |
| Observability | Cloud Logging / Monitoring / Managed Prometheus | [monitoring.tf](../../../infra/monitoring.tf), `podmonitoring.yaml` | none |

**Core design principles** (threaded through the whole course):

1. **Storage/compute separation** — bronze Parquet and Iceberg tables in GCS are the source of truth; ClickHouse is a derived serving layer (90-day TTL) rebuildable from bronze.
2. **Private first** — GKE nodes have no public IPs; ClickHouse is exposed only through an Internal LB to Dataflow workers in the same VPC.
3. **No static keys** — six single-purpose service accounts; ClickHouse obtains identity via Workload Identity; DB passwords live in Secret Manager.
4. **Immutable artifacts** — tag + digest double pinning, `:latest` banned, CVE gate enforced in CI.
5. **Low cost, evolvable** — zonal GKE (saves one control-plane fee and node replicas), Spot for the general pool, GCS auto-cooling, serverless pay-per-use.

### 1.2 End-to-End Production Architecture

```mermaid
flowchart LR
    subgraph EXT["Users / producers"]
        PROD["Event producer"]
        BI["BI / application queries"]
        OPS["Platform engineers<br/>gcloud / kubectl / terraform"]
    end

    subgraph GCP["GCP project (single VPC: lakehouse-env-vpc)"]
        PS["Pub/Sub<br/>events-raw + DLQ topic/sub"]
        DF["Dataflow streaming job<br/>lakehouse-env-stream-ingest"]
        DP["Dataproc Serverless<br/>bronze_to_iceberg / maintenance"]
        SCH["Cloud Scheduler<br/>daily-batch + weekly-maintenance"]
        WF["Cloud Workflows<br/>spark-batch"]
        GCS[("GCS lake bucket<br/>bronze / lakehouse / temp / deadletter / pipelines")]
        CAT["BigLake Metastore<br/>Iceberg REST Catalog"]
        SM["Secret Manager<br/>2 ClickHouse secrets"]
        AR["Artifact Registry<br/>docker repo: lakehouse"]
        MON["Cloud Monitoring / Logging<br/>alert policies + logs"]
        subgraph GKE["GKE private cluster lakehouse (zonal)"]
            NAT["Cloud NAT + Router"]
            subgraph GENERAL["node pool general (Spot, e2-standard-2)"]
                SYS["system components / optional stateless workloads"]
            end
            subgraph CHPOOL["node pool clickhouse (n2-standard-4, tainted)"]
                CH["ClickHouse Server<br/>StatefulSet + PVC"]
                KP["ClickHouse Keeper<br/>StatefulSet"]
            end
            ILB["Internal LoadBalancer<br/>svc clickhouse:8123/9000"]
            GMP["GMP + PodMonitoring<br/>scrapes :9363/metrics"]
        end
    end

    PROD -->|publish JSON| PS
    PS -->|subscription pull| DF
    DF -->|60s window Parquet| GCS
    DF -->|4s batched inserts| ILB
    DF -->|parse failures| GCS
    PS -.->|5 failed deliveries| PS
    ILB --> CH
    CH <-->|replication / DDL| KP
    CH -.->|metrics| GMP
    SCH -->|OAuth HTTP| WF
    WF -->|dataproc.batches.create| DP
    DP -->|MERGE INTO| GCS
    DP -->|REST| CAT
    CAT --- GCS
    BI -->|read-only account reader| ILB
    OPS -->|authorized network| GKE
    GMP --> MON
    DF -.->|logs/metrics| MON
    DF -->|secretAccessor| SM
    OPS -->|docker push + scan| AR
```

**Reading the diagram**:

- Only two entry paths: events into Pub/Sub, and humans into GCP (via IAM + authorized networks).
- All storage converges on one GCS bucket with prefix-based responsibilities; ClickHouse only interacts with the bucket's read permission, Keeper, and Dataflow.
- Dashed edges (DLQ, alerts) are **failure paths**. In production, alerts only notify once `alert_notification_channel_ids` is configured.
- Artifact Registry and Secret Manager are side-channel platform services: used at deploy time; at runtime only Dataflow reads a secret and nodes pull images.

### 1.3 Network Topology and Address Plan

[network.tf](../../../infra/network.tf) and [variables.tf](../../../infra/variables.tf) define every range:

| Range | Variable | Default | Purpose / notes |
| --- | --- | --- | --- |
| Node subnet | `subnet_cidr` | `10.10.0.0/20` | 4,094 usable addresses; Dataflow workers also live here |
| Pod secondary range | `pods_cidr` | `10.20.0.0/16` | VPC-native alias IPs, ~65k pods |
| Service secondary range | `services_cidr` | `10.21.0.0/20` | ClusterIP and ILB internal forwarding addresses |
| Private control plane | `master_ipv4_cidr_block` | `172.16.0.0/28` | Internally routed /28, non-overlapping with Pods/nodes |
| ClickHouse allowlist | `networkPolicy.allowedCidr` | `10.0.0.0/8` | Covers node/Pod ranges and Dataflow workers |

```mermaid
flowchart TB
    subgraph VPC["VPC lakehouse-env-vpc (routing_mode=REGIONAL, no auto subnets)"]
        SUB["subnet lakehouse-env-subnet 10.10.0.0/20<br/>private_ip_google_access = true"]
        PODS["secondary range pods 10.20.0.0/16"]
        SVC["secondary range services 10.21.0.0/20"]
        ROUTER["Cloud Router lakehouse-env-router"]
        NATG["Cloud NAT lakehouse-env-nat<br/>AUTO_ONLY, ALL_SUBNETWORKS_ALL_IP_RANGES"]
        MASTER["GKE control plane<br/>private 172.16.0.0/28 (+ endpoint gated by authorized networks)"]
        NODES["GKE nodes (no public IP)"]
    end
    PGA["Google APIs (PGA path)<br/>GCS / Pub/Sub / Secret Manager / Artifact Registry / Logging"]
    INET["Public internet (Docker Hub etc.)"]

    SUB --> PODS
    SUB --> SVC
    ROUTER --> NATG
    NODES --> SUB
    NODES -->|"10.10/20 and 10.20/16 alias routes"| MASTER
    NODES -->|"private_ip_google_access"| PGA
    NODES -->|"no external IP; egress via NAT"| NATG --> INET
```

**Expert notes**:

- `auto_create_subnetworks = false` is table stakes for production VPCs: every subnet and range is explicit, avoiding conflicts with organization ranges.
- `routing_mode = "REGIONAL"` shares routes among subnets in the VPC; fine for a single-region design, but cross-region multi-subnet designs need deliberate range planning.
- Plan for overlap early: if Dataflow, Dataproc, or another GKE cluster will join this VPC later, reserve `10.10.0.0/16`-sized space instead of only looking at today's `/20`.

### 1.4 Two Main Paths: Hot Path and Batch Path

**Hot path (seconds)**:

1. Producers publish JSON to `lakehouse-<env>-events-raw` (contract in README: `event_id`, `event_type`, `ts` required).
2. Dataflow pulls from subscription `lakehouse-<env>-events-stream`. Field validation failures go to `gs://<bucket>/deadletter/events/`; after 5 failed deliveries messages go to the DLQ topic (`max_delivery_attempts = 5`, backoff 1s–60s).
3. Valid events are written as 60s-window Parquet to bronze and batch-inserted every 4s into ClickHouse's `Distributed` entry table; `ReplicatedReplacingMergeTree` gives idempotency under at-least-once (queries use `FINAL`).
4. Workers read the writer password from the Secret Manager secret named by `--clickhouse_secret` (backed by `lakehouse-streaming`'s `secretAccessor` binding).

**Batch path (daily, idempotent)**:

1. Cloud Scheduler (`15 2 * * *` UTC) uses an OAuth token for `lakehouse-scheduler` to call the Workflows executions API.
2. Workflows (running as `lakehouse-orchestrator`) calls `dataproc.v1.projects.locations.batches.create` with `runtimeConfig.version = 2.3`, `environmentConfig.execution.serviceAccount = lakehouse-batch@...`, the Iceberg Spark properties, and `batch_args` (`--lookback-hours=24`).
3. Workflows polls `operations.get` every 30 seconds until `done`; on error it executes `raise op.error`.
4. Dataproc, running as `lakehouse-batch`, reads bronze and executes `MERGE INTO` on `lakehouse.silver.events` through the BigLake REST Catalog. The weekly job (`0 3 * * 0`) reuses the same workflow with different arguments to run `iceberg_maintenance.py`.

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer
    participant PS as Pub/Sub
    participant DF as Dataflow
    participant G as GCS bucket
    participant ILB as ClickHouse ILB
    participant CH as ClickHouse Server
    participant K as Keeper
    participant SCH as Cloud Scheduler
    participant WF as Cloud Workflows
    participant DP as Dataproc Serverless
    participant CAT as BigLake Catalog

    P->>PS: publish events-raw
    PS->>DF: subscription events-stream
    DF->>G: bronze/events 60s Parquet
    DF->>ILB: HTTP 8123 batched INSERT
    ILB->>CH: forward to server Pod
    CH->>K: coordination log / replication queue
    Note over DF: parse failure → deadletter/events
    SCH->>WF: POST executions (OAuth = scheduler SA)
    WF->>DP: batches.create (runtime SA = batch SA)
    loop poll every 30s
        WF->>DP: operations.get
    end
    DP->>G: read bronze (24h lookback)
    DP->>CAT: RESTCatalog MERGE INTO silver.events
    CAT-->>G: metadata points at data/manifest files under lakehouse/
```

### 1.5 Failure Domains and Blast Radius

```mermaid
flowchart TB
    subgraph ZONE["Zone asia-east1-a (single failure domain)"]
        CP["GKE control plane"]
        NP1["general node pool 1-3 nodes (Spot)"]
        NP2["clickhouse node pool 1-3 nodes (non-Spot)"]
        PVCS["PD SSD volumes (premium-rwo)"]
        SVC1["ClickHouse Pods + Keeper"]
    end
    subgraph REGION["Regional managed services"]
        PS2["Pub/Sub (replicated)"]
        GCS2["GCS regional bucket asia-east1"]
        SM2["Secret Manager (auto replication)"]
        DP2["Dataproc / Dataflow / Workflows"]
        AR2["Artifact Registry"]
        MON2["Cloud Monitoring / Logging"]
    end

    ZONE -.->|"zone outage: cluster and control plane unavailable"| IMP1["Real-time queries down<br/>batch still reads/writes GCS"]
    REGION -.->|"region outage: data plane fully down"| IMP2["Trigger DR plan (see 11.4)"]
```

| Failure | Impact | Mitigation in repo | Residual risk |
| --- | --- | --- | --- |
| ClickHouse Pod crash / node eviction | Single-replica dev loses queries; prod 2×2 tolerates one server Pod | Replicas + `ReplicatedReplacingMergeTree` + PDB + one-node-at-a-time surge | Single-replica dev has no redundancy |
| One Keeper lost | Prod 3-replica keeps quorum (2/3); single-replica dev becomes read-only | prod `keeper.replicas=3` | dev availability is low |
| ClickHouse pool exhausted (4 Pods need more nodes) | Pods Pending | `clickhouse_max_nodes=3` autoscaling; raise the cap | Compute capacity from requests (see 4.5) |
| Spot node reclaimed | general-pool Pods rescheduled | general pool autoscaling; ClickHouse pool never uses Spot | Don't put stateful workloads on general |
| Dataflow job fails | Hot path stalls; messages stay in Pub/Sub up to 7 days (`604800s`) | Redeploy with `make stream-deploy`; no data loss within retention | Depends on retention window |
| Pub/Sub backlog | Real-time lag grows | `stream_backlog` alert; raise `STREAM_MAX_WORKERS` | Threshold is a business decision |
| Zone-wide outage | Zonal GKE unavailable; regional services stay up | In-region rebuild possible; no automatic cross-zone failover | Explicit tradeoff of the cheap zonal design |
| Secret deleted / rotated wrongly | Dataflow cannot write to ClickHouse | Keep old versions for rollback; `versions disable` instead of destroy | Must follow the runbook |
| Terraform state lost/corrupted | Infrastructure out of control | Prod must migrate to GCS remote state with versioning ([backend.tf.example](../../../infra/backend.tf.example)) | Local state is a single point of failure |

### 1.6 Environment Strategy

The repository uses **one Terraform codebase + one Helm chart**, differentiated by variables and an overlay instead of forked copies:

| Dimension | dev (defaults) | prod (recommended overrides) | Source |
| --- | --- | --- | --- |
| Naming | `lakehouse-dev-*` / bucket `<project>-lakehouse-dev` | `lakehouse-prod-*` | `name_prefix = "lakehouse-${var.environment}"` |
| Cluster deletion protection | `false` | `true` (set false before destroying) | `deletion_protection` |
| Control-plane allowlist | `0.0.0.0/0` (lab default only) | office/VPN egress `/32` | `master_authorized_cidrs` |
| general pool Spot | `true` | recommend `false` | `general_spot` |
| ClickHouse pool | 1 node to start | ≥ 2 nodes to start, compute from requests | `clickhouse_min_nodes` |
| ClickHouse shape | 1 shard × 1 replica, 1 Keeper | 2 shard × 2 replica, 3 Keepers | `values-prod.yaml` |
| PDB / PodMonitoring | off | on (`minAvailable: 2`, 30s scrape) | `values-prod.yaml` |
| ILB source restriction | none | `10.0.0.0/8` | `loadBalancerSourceRanges` |
| Alert notifications | may be empty | channel IDs required | `alert_notification_channel_ids` |
| Remote state | optional | GCS backend + versioning mandatory | `backend.tf` |

```mermaid
flowchart LR
    DEV["dev environment<br/>same GCP project<br/>lakehouse-dev-*"] -->|"PR review + all CI green"| GATE{"Release gate<br/>docs/security.md §7 checklist"}
    GATE -->|"terraform.tfvars (prod)"| PROD["prod environment<br/>ideally a separate GCP project + state prefix"]
    GATE -->|"values-prod.yaml"| PROD
    DEV -.->|"shared image digests and CI gates"| PROD
    PROD -->|"deletion_protection=true"| GUARD["Anti-accident guardrails"]
    PROD -->|"alert_notification_channel_ids"| ONCALL["On-call notifications"]
```

**Expert note: variable separation is not security isolation.** Differentiating `environment=dev/prod` in one project lets the dev `lakehouse-streaming` service account hold project-level `dataflow.worker`, and project-level roles are shared. Bucket IAM is bucket-scoped (good), but roles like `dataflow.worker` and `dataproc.worker` are project-level. Real production isolation means **one GCP project per environment (or at least one folder) with an independent state**; the variable-driven design here is right for teaching and small teams and should be upgraded to per-environment roots/modules at organizational scale (see 11.3, 11.9).

### 1.7 Chapter 1 Self-Check

1. Why must ClickHouse use an Internal LoadBalancer instead of ClusterIP? (Answer: Dataflow workers are outside the cluster but inside the VPC; ClusterIP is unreachable, ILB provides a VPC-routable VIP.)
2. Why must `master_ipv4_cidr_block` not overlap `pods_cidr`? (Answer: VPC route conflicts; GKE rejects it.)
3. During an `asia-east1-a` outage, which data remains safe? (Answer: GCS and Pub/Sub data live in regional managed services; ClickHouse PVCs are zonal PDs and cannot be reattached in another zone automatically.)

---

## Chapter 2: Terraform Engineering — from HCL Basics to Production Patterns

### 2.1 HCL in a Nutshell

```hcl
# Variables: typed, described, defaulted; override with terraform.tfvars or -var
variable "zone" {
  description = "Single GKE zone"
  type        = string
  default     = "asia-east1-a"
}

# Locals: compose names once, avoid repetition
locals {
  name_prefix = "lakehouse-${var.environment}"
  bucket_name = var.bucket_name != "" ? var.bucket_name : "${var.project_id}-${local.name_prefix}"
}

# Outputs: consumed by other modules, scripts, CI
output "cluster_name" { value = google_container_cluster.lakehouse.name }

# Resources: referencing another resource's attribute creates an implicit dependency
resource "google_compute_subnetwork" "subnet" {
  name                     = "${local.name_prefix}-subnet"
  ip_cidr_range            = var.subnet_cidr
  private_ip_google_access = true
}

# Repeatable resources: for_each beats count (stable keys, no index drift)
resource "google_project_service" "apis" {
  for_each = toset(local.required_apis)
  project  = var.project_id
  service  = each.value
}

# Conditional blocks: dynamic + empty-list trick
dynamic "binary_authorization" {
  for_each = var.enable_binary_authorization ? [1] : []
  content { evaluation_mode = "PROJECT_SINGLETON_POLICY_ENFORCE" }
}
```

### 2.2 Map of `infra/`

| File | Responsibility | Key resources |
| --- | --- | --- |
| [versions.tf](../../../infra/versions.tf) | Terraform/provider constraints and defaults | `required_version >= 1.6.0`, `google ~> 6.0`, commented-out `backend "gcs"` |
| [main.tf](../../../infra/main.tf) | `locals` (names, bucket, API list, topics, secrets) + API enablement | `google_project_service.apis` (15 APIs) |
| [variables.tf](../../../infra/variables.tf) | All inputs incl. production toggles | regions, CIDRs, node pools, alerts, retention |
| [network.tf](../../../infra/network.tf) | VPC, subnet (with secondary ranges), Router, NAT | 4 `google_compute_*` resources |
| [storage.tf](../../../infra/storage.tf) | Bucket (UBLA/PAP/versioning/4 lifecycle rules), Artifact Registry, 2 secrets | 4 resources |
| [pubsub.tf](../../../infra/pubsub.tf) | Events topic + DLQ topic + streaming subscription (dead-letter/retry) + DLQ subscription | 4 resources |
| [iam.tf](../../../infra/iam.tf) | 6 service accounts + project/bucket/secret/SA-level bindings | 6 SAs + 20 bindings |
| [gke.tf](../../../infra/gke.tf) | GKE cluster + `general` and `clickhouse` node pools | 3 resources |
| [orchestration.tf](../../../infra/orchestration.tf) | Iceberg/Spark property assembly, one workflow, two Scheduler jobs | 3 resources |
| [monitoring.tf](../../../infra/monitoring.tf) | Two alert policies (DLQ and subscription backlog) | 2 resources |
| [outputs.tf](../../../infra/outputs.tf) | 17 outputs: bucket, cluster, kubeconfig command, SAs, secret IDs, registry prefix, etc. | Used by `Makefile` and humans |
| [backend.tf.example](../../../infra/backend.tf.example) | GCS remote-state example with 4-step instructions | copy to `backend.tf` |
| [terraform.tfvars.example](../../../infra/terraform.tfvars.example) | Production must-change list and capacity notes | copy to `terraform.tfvars` |
| [.terraform.lock.hcl](../../../infra/.terraform.lock.hcl) | Pins provider 6.50.0 with multi-platform hashes | must be committed |

### 2.3 Naming and `locals`

The `locals` in [main.tf](../../../infra/main.tf) are the single source of names:

```hcl
locals {
  name_prefix = "lakehouse-${var.environment}"
  bucket_name = var.bucket_name != "" ? var.bucket_name : "${var.project_id}-${local.name_prefix}"

  topic_events             = "${local.name_prefix}-events-raw"
  topic_dlq                = "${local.name_prefix}-events-dlq"
  subscription             = "${local.name_prefix}-events-stream"
  subscription_dlq         = "${local.name_prefix}-events-dlq-sub"
  clickhouse_secret        = "${local.name_prefix}-clickhouse-password"
  clickhouse_reader_secret = "${local.name_prefix}-clickhouse-reader-password"
}
```

- **Why it matters**: `monitoring.tf` builds alert filters from `local.subscription_dlq` / `local.subscription`; `orchestration.tf` names the workflow from `local.name_prefix`; `gke.tf` names the VPC from it. Changing the environment consistently renames everything.
- **Bucket naming**: `<project_id>-lakehouse-<environment>` is globally unique by construction; `bucket_name` can override it.
- **`required_apis`** (15 APIs): artifactregistry, biglake, bigquery, cloudscheduler, compute, container, containeranalysis, containerscanning, dataflow, dataproc, iam, pubsub, secretmanager, storage, workflows. The comment makes the point: managed services own patching and are the first layer reducing CVE exposure.

### 2.4 Variables, Outputs, References

- **Layering**: infrastructure shape (CIDRs, node pools, retention) lives in `variables.tf` with defaults; environment differences in `terraform.tfvars`; one-off overrides with `-var`. The `Makefile` `TF_VARS` passes only six values: `project_id`, `region`, `zone`, `environment`, `bucket_name`, `cluster_name`.
- **Outputs for automation**: `get_credentials_command` and `dataflow_subnetwork` save scripts from string-building; `catalog_warehouse` (`bl://projects/<p>/catalogs/<id>`) must match `bootstrap.sh`'s `--default-location gs://<bucket>/lakehouse` and `orchestration.tf`'s `local.catalog_warehouse`.
- **Cross-resource references**: `main_python_file_uri = "gs://${google_storage_bucket.lake.name}/pipelines/..."` in `orchestration.tf` creates ordering and follows bucket renames automatically.
- **Implicit dependency chain**: cluster references VPC/subnet → VPC first; node pools reference cluster and `google_service_account.nodes.email`; orchestration references `google_service_account.batch.email`.

### 2.5 `for_each`, `dynamic`, and `depends_on` (API Enablement Ordering)

Enabling APIs is the most common cause of a failed first apply in GCP. This repo uses **coarse-grained waiting**:

```hcl
resource "google_project_service" "apis" {
  for_each                   = toset(local.required_apis)
  project                    = var.project_id
  service                    = each.value
  disable_dependent_services = false   # do not cascade-disable other services on destroy
  disable_on_destroy         = false   # keep APIs enabled when the infra is destroyed
}

resource "google_compute_network" "vpc" {
  # ...
  depends_on = [google_project_service.apis]
}
```

- `disable_on_destroy = false` matters: otherwise `make tf-destroy` disables GCS/Container APIs, making rebuilds slow and possibly affecting other resources in the project.
- `depends_on = [google_project_service.apis]` waits for **all 15 APIs** — coarse but simple and reliable. Refinement: `depends_on = [google_project_service.apis["container.googleapis.com"]]` per resource shortens the first apply.
- **`for_each` over `count`**: addresses become `google_project_service.apis["storage.googleapis.com"]`; adding/removing an API does not rebuild others.
- **`dynamic` for optional nested blocks**: `gke.tf` uses `for_each = var.enable_binary_authorization ? [1] : []` for `binary_authorization`, and `dynamic "cidr_blocks"` over `var.master_authorized_cidrs`. Note `display_name` is hard-coded to `"admin"`; multiple CIDRs work but the duplicated name is less useful for auditing — could be keyed by index.

### 2.6 Provider Version Pinning and the Lock File

```hcl
terraform {
  required_version = ">= 1.6.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}
```

- `~> 6.0` allows `>= 6.0.0, < 7.0.0`; the resolved version is pinned by [.terraform.lock.hcl](../../../infra/.terraform.lock.hcl) to **6.50.0** (with 14 hashes). **Commit the lock file**: otherwise different engineers may resolve different minor versions.
- Upgrade flow: edit constraints or run `terraform init -upgrade` → review lock diff → `make tf-plan` in dev for schema changes (the repo passes `terraform validate` with 6.50.0) → merge.
- Provider 6.x notes: `google_container_cluster.deletion_protection` is passed explicitly (repo variable, default `false`); `google_workflows_workflow` also has `deletion_protection` (repo explicitly `false`); `force_destroy`, `public_access_prevention`, `uniform_bucket_level_access` are top-level bucket fields.
- CI pins `hashicorp/setup-terraform@v3` with `terraform_version: "1.14.3"` and runs `terraform init -backend=false -input=false` then `validate` — no remote state access, no credentials needed.

### 2.7 Remote State and Locking

Local state is a single point of failure: losing it makes Terraform try to recreate existing resources, and concurrent applies overwrite each other. Production follows [backend.tf.example](../../../infra/backend.tf.example):

```bash
# 1) Create the state bucket (separate name, versioning on, ideally a separate project)
gcloud storage buckets create gs://<your-tfstate-bucket> --location=asia-east1 --uniform-bucket-level-access
gcloud storage buckets update gs://<your-tfstate-bucket> --versioning

# 2) Copy the example to backend.tf and replace bucket
cp infra/backend.tf.example infra/backend.tf

# 3) Migrate local state to GCS (prefix data-lake-house)
terraform -chdir=infra init -migrate-state
terraform -chdir=infra state list | head
```

- **Locking**: the GCS backend uses a `.tflock` object. A second concurrent apply fails with `Error acquiring the state lock` and shows the holder. Never delete the lock unless you are sure the process is dead.
- **Versioning**: bucket versioning lets you restore a previous generation of the state file after an accident.
- **Sensitive values**: secrets stay out of Terraform — `storage.tf` creates *empty* secret containers and `bootstrap.sh` adds versions, so state never contains passwords. If `random_password` were introduced, the state bucket would become a high-sensitivity asset needing CMEK and least privilege.

### 2.8 Plan / Apply / Drift / Destroy Safety

| Action | Repo command | What you need to know |
| --- | --- | --- |
| Init | `make tf-init` | `terraform -chdir=infra init`; downloads provider, verifies lock |
| Plan | `make tf-plan` | Depends on `tf-init`; `plan $(TF_VARS) -out=tfplan` writes `infra/tfplan` |
| Apply | `make tf-apply` | Depends on `tf-init`, uses `-auto-approve`; **production should review `tfplan` and run `terraform -chdir=infra apply tfplan`** |
| Destroy | `make tf-destroy` | No `-auto-approve`; interactive confirmation |
| Drift detection | scheduled `make tf-plan` | Non-empty plan means drift (console edits, manual IAM) |
| Formatting | `make lint` / `terraform fmt -check -recursive` | Enforced in CI |

**Destroy safety (required reading)**:

1. **Data bucket**: `force_destroy = false` means Terraform **will not** delete a non-empty bucket — `terraform destroy` errors on the bucket and aborts, protecting bronze/lakehouse data. To really destroy it you must empty it manually (carefully!) or remove it from state first.
2. **GKE cluster**: with production `deletion_protection = true`, destroy fails; first set the variable to `false`, apply, then destroy.
3. **Secrets**: the secret containers can be destroyed, and their versions go with them; back up passwords first if needed.
4. **APIs stay on**: `disable_on_destroy = false`; rebuilds are faster.
5. **Order**: destroy reverses dependencies (workflow → scheduler → cluster → node pools → subnet → VPC; IAM bindings and SAs); the bucket acts as an "anchor" because of `force_destroy = false`.

### 2.9 Sensitive Values and `terraform.tfvars`

- `terraform.tfvars` should never hold secrets; this repo's tfvars only contains project ID, region, allowlisted CIDRs, capacity, notification channel IDs.
- **`terraform.tfvars` is auto-loaded**, `terraform.tfvars.example` is not. Command-line `-var` beats tfvars. So `make tf-plan ENVIRONMENT=dev` overrides an `environment = "prod"` in tfvars — always confirm the resource name prefix in the plan.
- Future sensitive variables should be `sensitive = true` and injected via `TF_VAR_xxx` or Secret Manager in CI. Outputs referencing sensitive values need `sensitive = true`; none of the 17 outputs is a secret (`clickhouse_secret_id` is a name, not a value).

### 2.10 Resource Dependency Graph and CI Plan Flow

```mermaid
flowchart TB
    API["google_project_service.apis<br/>for_each over 15 APIs"]
    VPC["VPC"] --> SUB["subnet + 2 secondary ranges"]
    SUB --> NAT["Router + Cloud NAT"]
    API --> VPC
    API --> BUCKET["GCS bucket (UBLA/PAP/versioning/lifecycle)"]
    API --> AR["Artifact Registry repo"]
    API --> SEC["Secret Manager x2 (empty containers)"]
    API --> PS["Pub/Sub topic x2 + subscription x2"]
    API --> CLUSTER["GKE cluster (Dataplane V2 / WI / private nodes)"]
    SUB --> CLUSTER
    CLUSTER --> NP["node pools general + clickhouse"]
    SANODES["SA lakehouse-nodes"] --> NP
    API --> SAs["6 service accounts"]
    BUCKET --> BIAM["bucket IAM: streaming/batch admin, orchestrator/clickhouse viewer"]
    SEC --> SIAM["secret IAM: streaming secretAccessor"]
    SAs --> PIAM["project-level IAM bindings x13"]
    SAs --> SA_IAM["SA-level IAM: orchestrator actAs batch; scheduler actAs orchestrator; WI clickhouse"]
    CLUSTER --> MONP["PodMonitoring (created by Helm, not Terraform)"]
    API --> ALERT["Cloud Monitoring alert policies x2"]
    PS --> ALERT
    SAs --> WF["Cloud Workflows + 2 Scheduler jobs"]
    PS --> WF
```

```mermaid
sequenceDiagram
    autonumber
    participant DEV as Engineer / PR
    participant CI as GitHub Actions (ci.yml)
    participant TF as Terraform (local or pipeline)
    participant GCS as GCS state bucket
    participant GCP as GCP APIs

    DEV->>CI: push / pull_request
    CI->>CI: unit tests → pip-audit → terraform fmt → init -backend=false → validate → helm lint/template → check-images
    CI-->>DEV: green before merge
    DEV->>TF: make tf-plan (TF_VARS, optional tfvars)
    TF->>GCS: read state + acquire tflock
    TF->>GCP: read-only refresh + write plan file
    TF-->>DEV: human review: add/change/destroy + resource name prefix
    DEV->>TF: terraform -chdir=infra apply tfplan (recommended in prod)
    TF->>GCS: write state (new generation, release lock)
    TF-->>DEV: outputs updated (e.g. get_credentials_command)
    DEV->>GCP: make bootstrap / make kubeconfig / make helm-install
```

### 2.11 Module vs Root Layout (Evolution Path)

The repository is a **single root module** (`infra/` with flat resources): no cross-module plumbing, one plan shows everything, fits teaching and small teams. Downsides: large blast radius, no per-component lifecycle, multi-environment needs copied directories or separate states.

| Layout | Fits | Cost |
| --- | --- | --- |
| Single root (current) | Single environment, teaching, POC | Coupled changes; no independent lifecycle |
| Root + child modules (`modules/network`, `modules/gke`, `modules/iam`, `modules/storage`) | Reuse across envs, team ownership | Interface design, `depends_on` across modules |
| One directory per env (`envs/dev`, `envs/prod`) calling the same modules | Recommended production shape | More files; needs Terragrunt or scripts |

```hcl
# Illustrative future child-module usage (not a file in this repo today)
module "network" {
  source      = "../../modules/network"
  project_id  = var.project_id
  region      = var.region
  environment = var.environment
}

module "gke" {
  source         = "../../modules/gke"
  network        = module.network.vpc_id
  subnetwork     = module.network.subnet_id
  pods_range     = module.network.pods_range_name
  services_range = module.network.services_range_name
}
```

### 2.12 Chapter 2 Self-Check

1. Difference between `google_project_iam_member` and `google_project_iam_binding`? (Answer: `_member` is additive and never removes others; `_binding` is authoritative and removes members not listed. Never use `_binding` for shared roles.)
2. What does `disable_on_destroy = false` do? (Answer: keeps GCP APIs enabled when the infrastructure is destroyed, avoiding slow rebuilds and side effects.)
3. Why commit the lock file? (Answer: pins exact provider version and checksums for reproducible `init` everywhere.)
4. What happens to a bucket with `force_destroy = false` during `terraform destroy`? (Answer: if non-empty, deleting the bucket errors and destroy aborts — protection, not a bug.)

---

## Chapter 3: GCP Networking & GKE Production Architecture

### 3.1 VPC-native Clusters and Secondary Ranges

The key lines in [gke.tf](../../../infra/gke.tf):

```hcl
resource "google_container_cluster" "lakehouse" {
  networking_mode   = "VPC_NATIVE"
  datapath_provider = "ADVANCED_DATAPATH"   # Dataplane V2, native NetworkPolicy enforcement

  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }
}
```

- **VPC-native (alias IP)** is the default and only recommended mode: Pod IPs come from the subnet's secondary range, Service IPs from a second one. GKE creates firewall rules so Pods and nodes are directly routable in the VPC — this is why Dataflow workers in `10.10.0.0/20` can reach ClickHouse Pods in `10.20.0.0/16` through the ILB.
- **Capacity**: `pods_cidr = 10.20.0.0/16` gives ~65,536 addresses; by default each node reserves a /24 for up to 110 Pods, so the range supports roughly 256 node-sized allocations. Current max node counts are tiny; if `general_max_nodes` ever grows to hundreds, re-check the Pod range first.
- **Service range** `/20` gives ~4,094 Service addresses and also backs internal forwarding for the ILB.
- **Names must match the subnet**: `ip_allocation_policy` references `range_name = "pods"` and `"services"` from [network.tf](../../../infra/network.tf); renaming one side without the other fails the plan with "secondary range not found".

### 3.2 Private Nodes, Cloud NAT, and Private Google Access

```hcl
resource "google_compute_subnetwork" "subnet" {
  private_ip_google_access = true
  secondary_ip_range { range_name = "pods"     ip_cidr_range = var.pods_cidr }
  secondary_ip_range { range_name = "services" ip_cidr_range = var.services_cidr }
}

resource "google_compute_router_nat" "nat" {
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"
  log_config { enable = false filter = "ERRORS_ONLY" }
}
```

| Traffic type | Destination | Path | Notes |
| --- | --- | --- | --- |
| Pull Artifact Registry images | `*.pkg.dev` / `*.gcr.io` | PGA (Google API routes) | Requires `private_ip_google_access=true`; node SA has `roles/artifactregistry.reader` |
| Pull Docker Hub images (default values) | `registry-1.docker.io`, `auth.docker.io` | Cloud NAT | Removed once images are mirrored to Artifact Registry (Chapter 8) |
| Cloud Logging / Monitoring / Secret Manager | Google APIs | PGA | Internal Google routes for nodes and Dataflow |
| `kubectl` to control plane | GKE API endpoint | Public/private + `master_authorized_networks` | See 3.3 |
| Dataflow worker → ClickHouse ILB | ILB address in `10.10.0.0/20` | In-VPC routing | No NAT, no internet |
| Pod → non-Google internet | Public internet | Cloud NAT (`AUTO_ONLY`) | NAT is needed only because default values pull from Docker Hub |

```mermaid
flowchart LR
    subgraph GKE["GKE private nodes (no external IP)"]
        POD["Pod (Pod IP 10.20.x.x)"]
        KUBE["kubelet / system components"]
    end
    META["GKE Metadata Server<br/>(intercepts 169.254.169.254 on nodes)"]
    CTRL["GKE control plane<br/>private 172.16.0.x / public endpoint"]
    PGA["Private Google Access routes<br/>*.googleapis.com / *.pkg.dev"]
    NAT["Cloud NAT (AUTO_ONLY)"]
    NET["Public internet: Docker Hub etc."]

    POD -->|"metadata.google.internal"| META
    POD -->|"Google APIs (GCS/Secret/Logging)"| PGA
    KUBE -->|"pull images from pkg.dev"| PGA
    KUBE -->|"pull images from Docker Hub"| NAT --> NET
    POD -->|"any non-Google egress"| NAT
    KUBE -->|"HTTPS 443 + OAuth"| CTRL
    ADMIN["Engineer kubectl"] -->|"source IP must be inside master_authorized_cidrs"| CTRL
```

- `log_config { enable = false }` saves cost; when debugging NAT, temporarily enable logs (or use `ERRORS_ONLY` and query `resource.type="nat_gateway"` in Cloud Logging).
- `AUTO_ONLY` allocates external IPs on demand and does not give fixed egress IPs; downstream IP allowlists require `MANUAL_ONLY` with reserved static addresses.

### 3.3 Private Control Plane and Master Authorized Networks

```hcl
private_cluster_config {
  enable_private_nodes    = true
  enable_private_endpoint = false
  master_ipv4_cidr_block  = var.master_ipv4_cidr_block
}

master_authorized_networks_config {
  dynamic "cidr_blocks" {
    for_each = var.master_authorized_cidrs
    content { cidr_block = cidr_blocks.value display_name = "admin" }
  }
}
```

- `enable_private_nodes = true`: nodes have internal IPs only; the control plane talks to them over `172.16.0.0/28`.
- `enable_private_endpoint = false`: **the control plane still has a public endpoint**, but accepts connections only from `master_authorized_cidrs`. The default is `["0.0.0.0/0"]` — convenient for dev, and **the high-risk default that production must narrow**.
- Production tfvars should list office/VPN egress IPs, e.g. `master_authorized_cidrs = ["203.0.113.10/32"]` (see [terraform.tfvars.example](../../../infra/terraform.tfvars.example)). Setting `enable_private_endpoint = true` removes the public endpoint entirely but requires bastion/IAP-tunnelled `kubectl`; the repo does not enable it because it would break the standard `make kubeconfig` flow.
- Verification command:

```bash
gcloud container clusters describe lakehouse --zone "$ZONE" --project "$PROJECT_ID" \
  --format="yaml(privateClusterConfig, masterAuthorizedNetworksConfig, masterIpv4CidrBlock)"
```

### 3.4 Dataplane V2 and NetworkPolicy

- `datapath_provider = "ADVANCED_DATAPATH"` is **GKE Dataplane V2**: a Cilium/eBPF dataplane that **enforces Kubernetes NetworkPolicy natively** (no Calico add-on), adds network logging and lower forwarding latency.
- NetworkPolicy is allow-list based: once a Pod is selected by a policy with `policyTypes: [Ingress]`, only explicitly allowed sources/ports may enter.
- The repository's NetworkPolicies are created by the Helm chart (`charts/clickhouse/templates/networkpolicy.yaml`) rather than Terraform, because they share the workload lifecycle.

```mermaid
flowchart TB
    subgraph CLUSTER["GKE cluster (Dataplane V2)"]
        subgraph NSLK["namespace: lakehouse"]
            SERVER["clickhouse-server Pods<br/>app.kubernetes.io/name=clickhouse<br/>component=server"]
            KEEPER["clickhouse-keeper Pods<br/>component=keeper"]
        end
        OTHER["Pods in other namespaces"]
    end
    DATAFLOW["Dataflow workers<br/>10.10.0.x"]
    BI["BI / bastion<br/>inside 10.0.0.0/8"]
    INET["Public sources"]

    DATAFLOW -->|"TCP 8123/9000 allowed (ipBlock 10.0.0.0/8)"| SERVER
    BI -->|"TCP 8123 allowed"| SERVER
    SERVER -->|"TCP 8123/9000/9009/9010 allowed (same-release Pods)"| SERVER
    SERVER -->|"TCP 9181/9234 allowed (same-release Pods)"| KEEPER
    OTHER -->|"Pod IPs are in 10.20.0.0/16, inside 10.0.0.0/8 → also allowed"| SERVER
    OTHER -->|"denied by default (Keeper allows same-release Pods only)"| KEEPER
    INET -->|"denied by default (and the Service is an ILB)"| SERVER
```

**Policy details** (`networkpolicy.yaml`):

- Server ingress rule 1: `from: podSelector` matching `app.kubernetes.io/name=clickhouse` and `app.kubernetes.io/instance=<release>` (replication and distributed queries inside the release), ports 8123, 9000, 9009, 9010.
- Server ingress rule 2: `from: ipBlock 10.0.0.0/8`, ports 8123, 9000, 9009. Covers the node subnet, Pod range and Dataflow subnet.
- Keeper ingress: only same-release Pods on 9181 (client) and 9234 (raft); never VPC-wide.
- **Important boundary (must understand)**: `ipBlock: 10.0.0.0/8` also covers the Pod range `10.20.0.0/16`, so **any Pod in any namespace** matches this rule for server ports 8123/9000/9009. The "cluster-internal component only" isolation truly holds only for Keeper. To isolate the server per namespace, tighten `allowedCidr` to the **node subnet + Dataflow subnet** (e.g. `10.10.0.0/20`) and verify the source address preserved through the ILB; otherwise rely on Kubernetes auth/RBAC (the username/password on 8123 is still required).
- No Egress policy: ClickHouse can reach Keeper, the metadata server and logging. High-compliance setups can add `policyTypes: [Ingress, Egress]` and explicitly allow DNS (53), Keeper, and the metadata server.

### 3.5 Node Pool Design: Taints, Spot, Autoscaling, Upgrade Settings

| Property | general pool | clickhouse pool |
| --- | --- | --- |
| Machine type / variable | `general_machine_type = e2-standard-2` | `clickhouse_machine_type = n2-standard-4` |
| Autoscaling | `general_min_nodes=1` .. `general_max_nodes=3` | `clickhouse_min_nodes=1` .. `clickhouse_max_nodes=3` |
| Spot | default `true` (`general_spot`) | hard-coded `false` |
| Labels | `app=lakehouse` | `app=lakehouse` + `workload=clickhouse` |
| Taints | none | `workload=clickhouse:NO_SCHEDULE` |
| Disk | 50GB `pd-balanced` | 50GB `pd-balanced` |
| Image / boot | `COS_CONTAINERD` + Secure Boot + Integrity Monitoring | same |
| Node SA | `lakehouse-nodes` + `GKE_METADATA` | same |
| Management | `auto_repair=true`, `auto_upgrade=true` | same |
| Upgrade settings | `SURGE`, `max_surge=1`, `max_unavailable=0` | same |

```mermaid
flowchart LR
    POD["ClickHouse Pod template<br/>nodeSelector: workload=clickhouse<br/>toleration: workload=clickhouse:NoSchedule"] -->|"only the clickhouse pool carries this taint/label"| NPCH["clickhouse pool<br/>n2-standard-4 / non-Spot"]
    OTHERPOD["Regular Pods (no toleration)"] -->|"cannot tolerate the taint → never scheduled on clickhouse pool"| NPGEN["general pool<br/>e2-standard-2 / Spot"]
    NPCH -->|"unsatisfied requests / scale-up"| CA1{"cluster autoscaler<br/>1 ≤ nodes ≤ 3"}
    NPGEN --> CA2{"cluster autoscaler<br/>1 ≤ nodes ≤ 3"}
    CA1 -->|"scale up"| NPCH
    CA2 -->|"scale up"| NPGEN
```

**Design notes**:

1. **Dedicated pool + taint**: ClickHouse is stateful and sensitive to CPU/memory/disk latency. `NO_SCHEDULE` keeps general workloads out; ClickHouse Pods land there via `nodeSelector` + `toleration` (top-level values in [values.yaml](../../../charts/clickhouse/values.yaml)). Note Keeper and Server share the same top-level `nodeSelector`/`tolerations`, so Keeper also runs on the clickhouse pool.
2. **Spot tradeoff**: Spot VMs can be preempted with a 30-second notice at a large discount. The general pool defaults to Spot (stateless, reschedulable); the clickhouse pool hard-codes `spot = false` so stateful replicas are not bulk-reclaimed. Production should also set `general_spot = false` (the tfvars example says so).
3. **`SURGE` + `max_surge=1` + `max_unavailable=0`**: node upgrades/repairs create one new node, wait for it, then drain and delete one old node — capacity never shrinks. Together with the prod PDB (`minAvailable: 2`) and multiple ClickHouse replicas, replicas stay online during upgrades. The price is one spare node slot during upgrades, so `clickhouse_max_nodes` should reserve at least +1.
4. **`auto_upgrade=true` + maintenance window**: node auto-upgrades only happen inside `daily_maintenance_window.start_time = "18:00"` UTC; control-plane upgrades follow `release_channel` (default `REGULAR`) within the same window. `auto_repair=true` rebuilds NotReady nodes automatically.
5. **`workload_metadata_config { mode = "GKE_METADATA" }`** is a prerequisite for Workload Identity (Chapter 5). `oauth_scopes = ["https://www.googleapis.com/auth/cloud-platform"]` gives the node SA full scope; the actual boundary is IAM (the node SA has only its 5 roles).
6. **COS + Containerd**: a minimal, immutable host OS plus Shielded VM (Secure Boot + Integrity Monitoring) shrinks the host attack surface; Containerd is the GKE default runtime.

### 3.6 Upgrades, Maintenance Windows, Release Channels

| Mechanism | Repo setting | Notes |
| --- | --- | --- |
| Release channel | `kubernetes_release_channel = "REGULAR"` | Control-plane upgrade cadence; `RAPID` for features, `STABLE` for conservatism |
| Daily maintenance window | `maintenance_window_start = "18:00"` UTC | Node auto-upgrades roll only in this 4-hour window; control-plane upgrades are gated too |
| Node auto-upgrade | `management { auto_upgrade = true }` | Nodes/pools follow the channel |
| Node auto-repair | `management { auto_repair = true }` | NotReady nodes rebuilt automatically |
| Surge settings | `SURGE` / `1` / `0` | Add first, remove second |
| Node draining | GKE cordons and drains automatically | Constrained by PDB; prod ClickHouse has `terminationGracePeriodSeconds` 180s |

| Strategy | Mechanism | Pros/cons | When |
| --- | --- | --- | --- |
| Surge (current) | Add new node(s), then drain old one by one | No capacity loss; needs quota headroom (`max_surge=1`) | Most cases |
| `max_unavailable=1` | Drain first, then add | Less quota, faster; temporary capacity dip | Tight budgets, tolerant workloads |
| Blue/green node pool (manual) | New pool → migrate workloads → delete old pool | Full control, easy rollback; needs orchestration | Big ClickHouse versions, runtime/kernel changes |
| Channel auto-upgrade + optional exclusions | `maintenance_policy` also supports `maintenance_exclusion` | Repo configures none; add temporarily for business freeze days | Critical business dates |

**Production advice**: don't expect an immediate upgrade after editing cluster fields — upgrades follow the channel cadence. Observe the same channel's rollout in dev first, and watch `system.replicas.is_readonly` to make sure restarts don't leave replicas read-only for long.

### 3.7 Shielded Nodes, Binary Authorization, Image Notes

- `enable_shielded_nodes = true` enables Shielded VM at cluster level and explicitly on node pools (Secure Boot + Integrity Monitoring). The vTPM is GKE-managed.
- **Binary Authorization**: toggled by `enable_binary_authorization` through `dynamic "binary_authorization"` with `evaluation_mode = "PROJECT_SINGLETON_POLICY_ENFORCE"`. Prerequisites: configure attestors and attestations (or a simple "only allow this registry" policy), mirror images to Artifact Registry, configure the project policy, then set the variable to `true`. Enabling it without a policy rejects all Pod creation (including system workloads), so the default `false` is the safe state.
- Binary Authorization checks Pod creation in the cluster; it does not replace Artifact Analysis vulnerability scanning — the controls are complementary (Chapter 8).

### 3.8 Chapter 3 Self-Check

1. Why aren't general-pool Pods scheduled onto the clickhouse pool? (Answer: the clickhouse pool has a `NoSchedule` taint that general Pods don't tolerate.)
2. Which network path do images from Docker Hub take? And from Artifact Registry? (Answer: Docker Hub goes out through Cloud NAT; Artifact Registry uses Private Google Access.)
3. With `enable_private_endpoint = false`, is the control plane public? (Answer: it has a public endpoint reachable only from `master_authorized_cidrs`; the default `0.0.0.0/0` must be narrowed in production.)
4. What does `max_surge=1, max_unavailable=0` mean for clickhouse pool upgrades? (Answer: one extra node of quota during upgrades; old nodes drained one at a time; no capacity loss.)

---

## Chapter 4: Kubernetes Workload Productionization & Helm Chart Deep Dive

### 4.1 Workload Object Selection

| Need | Object | Repo choice |
| --- | --- | --- |
| Stateless, freely replaceable | Deployment | not used (only ClickHouse in this repo) |
| Stable network identity, dedicated storage, ordered identity | StatefulSet + headless Service + `volumeClaimTemplates` | `clickhouse-server`, `clickhouse-keeper` |
| Stable in-cluster DNS | headless Service (`clusterIP: None`) | `clickhouse-server-headless`, `clickhouse-keeper-headless` |
| In-VPC exposure | Service `type: LoadBalancer` + Internal annotation | `svc/clickhouse` (8123/9000) |
| One-shot / scheduled | Job / CronJob | not used (batch handled by Dataproc) |
| Node daemon | DaemonSet | not used |

### 4.2 Stable DNS: Headless Services and `publishNotReadyAddresses`

ClickHouse must discover peers by hostname at boot, and Keeper forms a Raft group where nodes need to resolve neighbors that are not Ready yet:

```yaml
apiVersion: v1
kind: Service
metadata:
  name: clickhouse-server-headless
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  ports:
    - { name: http, port: 8123, targetPort: 8123 }
    - { name: native, port: 9000, targetPort: 9000 }
  selector:
    app.kubernetes.io/name: clickhouse
    app.kubernetes.io/instance: clickhouse
    app.kubernetes.io/component: server
```

- A headless Service publishes A records `<pod>.<svc>.<ns>.svc.cluster.local` per selected Pod.
- `publishNotReadyAddresses: true` publishes DNS even before readiness passes. **Why essential**: Keeper nodes need to resolve peers that started but are not Ready yet; ClickHouse replication metadata hard-codes all replica hostnames — without DNS for unready Pods, the cluster deadlocks.
- Hostnames are generated per ordinal in `configmap-server.yaml`: `clickhouse-server-<ordinal>.clickhouse-server-headless.<namespace>.svc.cluster.local`, matching StatefulSet `serviceName: clickhouse-server-headless`.

### 4.3 External Exposure: Internal LoadBalancer Service

```yaml
metadata:
  name: clickhouse
  annotations:
    networking.gke.io/load-balancer-type: Internal
spec:
  type: LoadBalancer
  # set only by the prod overlay:
  # loadBalancerSourceRanges: ["10.0.0.0/8"]
  ports:
    - { name: http,   port: 8123, targetPort: 8123 }
    - { name: native, port: 9000, targetPort: 9000 }
```

- GKE translates `networking.gke.io/load-balancer-type: Internal` into an **internal TCP load balancer** with a private VIP reachable only from the VPC/connected networks — never published to the internet.
- **Why an ILB**: Dataflow workers run on GCE VMs in your subnet (not GKE Pods) and cannot reach ClusterIP; they must reach ClickHouse port 8123 directly. `Makefile` extracts the IP with `kubectl -n lakehouse get svc clickhouse -o jsonpath='{.status.loadBalancer.ingress[0].ip}'` for `--clickhouse_host`.
- `loadBalancerSourceRanges: ["10.0.0.0/8"]` (prod overlay) adds a source restriction at the LB layer; dev leaves it empty (VPC-wide reachable, still subject to NetworkPolicy).
- **Cost**: ILB has an hourly forwarding-rule charge; switch `server.service.type` to `ClusterIP` if only in-cluster access is needed (the `values.yaml` comment says so).

### 4.4 Probes: Readiness, Liveness, Startup

Both server and Keeper define readiness and liveness (no `startupProbe`; cold start is covered by `initialDelaySeconds`):

| Container | readiness | liveness | Notes |
| --- | --- | --- | --- |
| clickhouse | exec `clickhouse-client --user lakehouse --password "$CH_WRITER_PASSWORD" --query "SELECT 1"`; `initialDelaySeconds=15`, `periodSeconds=10`, `timeoutSeconds=5` | same command; `initialDelaySeconds=60`, `periodSeconds=20`, `timeoutSeconds=5`, `failureThreshold=6` | proves authentication and query execution, not just an open port |
| keeper | `tcpSocket: 9181`; `initialDelaySeconds=10`, `periodSeconds=10` | `tcpSocket: 9181`; `initialDelaySeconds=30`, `periodSeconds=20`, `failureThreshold=6` | Keeper has no auth; TCP connect is enough |

**Best-practice comparison**:

- `startupProbe` (not used here): if cold start can exceed `initialDelaySeconds + failureThreshold × periodSeconds` (currently ~60 + 6×20 = 180s), add a startup probe so liveness doesn't kill a recovering server. On 500Gi production volumes ClickHouse recovery can exceed 180s — **recommended evolution**: add a `startupProbe` exec `SELECT 1` (`failureThreshold=30`, `periodSeconds=10`) or raise the liveness `initialDelaySeconds`.
- Using `$CH_WRITER_PASSWORD` inside `bash -c` instead of embedding the password in the probe args avoids leaking it via `kubectl describe pod`. Easy to miss, important.
- Readiness failure removes the Pod from Service endpoints (headless DNS still publishes it) and stops ILB traffic; liveness failure restarts the container.
- Grace periods: Keeper 60s, Server 180s. On deletion kubelet sends SIGTERM; ClickHouse needs time to flush and close Keeper sessions or replicas may be marked read-only and require repair.

### 4.5 Resource Requests/Limits and Scheduling Arithmetic

| Component | Env | requests | limits | Storage |
| --- | --- | --- | --- | --- |
| keeper | dev (×1) | 200m / 512Mi | 1 / 1Gi | 10Gi `premium-rwo` |
| keeper | prod (×3) | 500m / 1Gi | 2 / 2Gi | 20Gi |
| server | dev (×1) | 1 / 4Gi | 3 / 12Gi | 100Gi |
| server | prod (×4, 2 shard × 2 replica) | 2 / 8Gi | 6 / 24Gi | 500Gi |

**Scheduling arithmetic (prod overlay)**: `n2-standard-4` has 4 vCPU / 16 GiB; GKE reserves some capacity, so allocatable CPU is slightly below 4 cores. With 2 vCPU / 8 GiB requests per server Pod:

- Only **one** server Pod fits per node (two would need 4 vCPU, typically above allocatable); 4 server Pods therefore need **4 clickhouse nodes**, plus 3 Keeper Pods (0.5 vCPU / 1Gi each, shareable but spread by `topologySpreadConstraints`). The README's `clickhouse_min_nodes = 2` is the starting minimum; precise sizing suggests `clickhouse_min_nodes ≥ 4` and `clickhouse_max_nodes ≥ 6` (one spare for `max_surge=1`) or `n2-standard-8` (commented in the tfvars example).
- `topologySpreadConstraints` uses `maxSkew: 1`, `topologyKey: kubernetes.io/hostname`, `whenUnsatisfiable: ScheduleAnyway` — best-effort spreading only; `DoNotSchedule` would hard-enforce (e.g. one Keeper per node) but can leave Pods Pending when nodes are scarce.
- Storage: `premium-rwo` maps to PD SSD (`pd.csi.storage.gke.io`) and supports online volume expansion. Note StatefulSet `volumeClaimTemplates` cannot be updated in place — changing `server.storage` requires patching PVCs with `kubectl` or recreating the StatefulSet; a classic StatefulSet trap.
- `max_server_memory_usage_to_ram_ratio = 0.8` (`configmap-server.yaml`) caps ClickHouse at 80% of container memory; with a 12Gi limit, ClickHouse self-limits to ~9.6Gi, leaving headroom against OOMKill. Re-evaluate when changing limits.

### 4.6 PodDisruptionBudget and Topology Spread

```yaml
# charts/clickhouse/templates/pdb.yaml (enabled only by the prod overlay)
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: clickhouse-server
spec:
  minAvailable: 2
  selector:
    matchLabels:
      app.kubernetes.io/name: clickhouse
      app.kubernetes.io/instance: clickhouse
      app.kubernetes.io/component: server
```

- A PDB constrains **voluntary** disruptions only (node drain, cluster upgrades, `kubectl drain`), not crashes/evictions/OOM.
- With 4 server Pods, `minAvailable: 2` allows at most 2 simultaneously disrupted — exactly "at least one replica per shard" (`values-prod.yaml` comment). With 4 nodes, a drain affects one Pod at a time; with 2 nodes holding 2 Pods each, a drain removes 2 at once (allowed but temporarily reduced).
- Keeper has no PDB: 3 Keeper replicas tolerate one failure; draining two at once loses Raft quorum and makes ClickHouse read-only. **Risk note**: with ≥3 nodes and effective topology spread, a drain takes one Keeper at a time; otherwise add a Keeper PDB (`minAvailable: 2`) — a worthwhile enhancement.
- PDB + `max_unavailable=0, max_surge=1` coexist: cluster upgrades drain one node at a time and never get stuck.

### 4.7 securityContext Hardening, Field by Field

**Pod-level** (identical for server and keeper):

```yaml
securityContext:
  runAsNonRoot: true
  runAsUser: 101
  runAsGroup: 101
  fsGroup: 101
  seccompProfile:
    type: RuntimeDefault
```

**Container-level** (identical for server and keeper):

```yaml
securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities:
    drop: ["ALL"]
```

| Field | Effect | Why this repo sets it |
| --- | --- | --- |
| `runAsNonRoot` + uid/gid 101 | forces non-root (the ClickHouse image's `clickhouse` user is 101) | blocks root in container after escape |
| `fsGroup: 101` | PVC group ownership 101 so the Pod can write data | works with read-only rootfs: only volumes are writable |
| `seccompProfile: RuntimeDefault` | runtime default seccomp allowlist | shrinks syscall surface |
| `allowPrivilegeEscalation: false` | blocks setuid escalation | breaks privilege-escalation chains |
| `readOnlyRootFilesystem: true` | root filesystem immutable | image cannot be modified; all write paths are explicit mounts |
| `capabilities.drop: ["ALL"]` | drops all Linux capabilities | least privilege (ClickHouse needs none) |
| Writable mounts | `data` (PVC), `logs`/`run`/`tmp` (emptyDir) | the only writable paths under a read-only root |
| Config mounts | three XML files read-only via `subPath` | config is not baked into the image; auditable and versioned |

**Locking the image's `default` user** (`users-default.xml` in `configmap-server.yaml`):

```xml
<users>
  <default>
    <password replace="replace"></password>
    <networks replace="replace">
      <ip>127.0.0.1</ip>
      <ip>::1</ip>
    </networks>
  </default>
</users>
```

The upstream `default` user may have no password and accept any source; `replace="replace"` overrides the baked config and restricts it to loopback. Cross-Pod access must use `lakehouse` (writer) or `reader` (read-only).

**Account separation** (`users-lakehouse.xml`): `lakehouse` uses the `default` profile (write + DDL), `reader` uses a custom `readonly` profile (`readonly=1`); both passwords come from environment variables via `from_env`, backed by the Kubernetes Secret `clickhouse-credentials` (`values.yaml`: `auth.existingSecret`). No plaintext password exists in the chart or values.

### 4.8 `automountServiceAccountToken` and `terminationGracePeriodSeconds`

- Keeper sets `automountServiceAccountToken: false`: it never calls the Kubernetes or Google APIs. Server keeps the default because the chart does not disable it; the flag controls the Kubernetes API token volume, whereas Workload Identity uses the GKE metadata server and the Pod's `serviceAccountName`. High-compliance setups can disable it on server too after confirming nothing calls the K8s API.
- `terminationGracePeriodSeconds`: server 180s, keeper 60s. Kubernetes sends SIGTERM and waits, then SIGKILL. Server needs the time for merges and Keeper session teardown; too short a grace period on 500Gi volumes can leave replicas needing repair.

### 4.9 StatefulSet Rolling Update Mechanics

- StatefulSets update Pods **in reverse ordinal order**, one at a time, waiting for each to become Ready.
- `podManagementPolicy: Parallel` affects **creation/deletion ordering** only (parallel creation speeds first boot and Keeper quorum formation); it does **not** change RollingUpdate order.
- `updateStrategy` is unset → default `RollingUpdate` (partition 0).
- `serviceName: <fullname>-server-headless` gives stable DNS; `volumeClaimTemplates` name PVCs `data-clickhouse-server-<ordinal>`.
- Rebuild triggers: (1) `helm upgrade` changing the Pod template (image, env, resources, probes); (2) ConfigMap content changes → `checksum/config` annotation (`include (print $.Template.BasePath "/configmap-server.yaml") . | sha256sum`) changes → Pod template hash changes → automatic rollout; (3) `kubectl rollout restart statefulset/clickhouse-server` (used during password rotation).
- `helm upgrade --wait --timeout 15m` (`Makefile`) waits for the StatefulSet to be ready; on 4 × 500Gi production volumes 15 minutes may be tight — raise `--timeout` if needed.

### 4.10 Helm Chart Structure and Render Pipeline

```
charts/clickhouse/
├── Chart.yaml              # apiVersion v2, name clickhouse, version 0.1.0, appVersion "26.3"
├── values.yaml             # dev defaults
├── values-prod.yaml        # prod overlay (2 shard × 2 replica, Keeper 3, PDB, PodMonitoring)
└── templates/
    ├── _helpers.tpl            # fullname / selectorLabels / labels / keeperImage / serverImage / serviceAccountName
    ├── configmap-keeper.yaml   # one XML per Keeper (server_id, raft topology)
    ├── configmap-server.yaml   # config.xml + users-lakehouse.xml + users-default.xml
    ├── serviceaccount.yaml     # KSA + Workload Identity annotation
    ├── keeper.yaml             # headless Service + StatefulSet
    ├── server.yaml             # headless Service + ILB Service + StatefulSet
    ├── networkpolicy.yaml      # server + keeper ingress policies
    ├── pdb.yaml                # server only, enabled in prod
    ├── podmonitoring.yaml      # GMP PodMonitoring, enabled in prod
    └── NOTES.txt               # post-install hints (Chinese)
```

```mermaid
flowchart LR
    V["values.yaml<br/>(defaults)"] --> MERGE["Helm value merge<br/>right overrides left"]
    VP["-f values-prod.yaml<br/>(overlay)"] --> MERGE
    SET["--set serviceAccount.gcpServiceAccount=..."] --> MERGE
    MERGE --> TPL["Template render<br/>_helpers.tpl + range/dynamic"]
    TPL --> CM["ConfigMap x2"]
    TPL --> STS["StatefulSet x2"]
    TPL --> SVC["Service x4"]
    TPL --> SEC["ServiceAccount"]
    TPL --> NP["NetworkPolicy x2"]
    TPL --> PDB["PodDisruptionBudget (conditional)"]
    TPL --> PM["PodMonitoring (conditional)"]
    CM --> HASH["checksum/config annotation<br/>sha256sum(rendered ConfigMap)"]
    HASH --> STS
    STS --> API["Kubernetes API<br/>helm upgrade --install --wait"]
    API --> HELMREV["Helm release revision<br/>stores manifest + values; rollback-able"]
```

- **Merge rules**: `values.yaml` as base, `-f` files deep-merged in order, `--set` highest precedence. `values-prod.yaml` contains only differences (overlay pattern).
- **`_helpers.tpl`**: `clickhouse.fullname` (release name if it contains the chart name, else `<release>-<chart>`); `selectorLabels` vs `labels` (immutable selectors vs metadata like `helm.sh/chart`, `managed-by`); `serverImage`/`keeperImage` emit `repo:tag@digest` when a digest is set (double pinning). `serviceAccountName` falls back to fullname.
- **`checksum/config`**: renders the ConfigMap, hashes it, and stamps the hash on the Pod template so config changes trigger rollouts. Only works for templates rendered at install time (not `lookup`).
- **Conditionals**: `networkPolicy.enabled`, `server.podDisruptionBudget.enabled`, `and server.metrics.enabled server.metrics.podMonitoring.enabled`, `serviceAccount.create`, and the ILB annotation block `or (and (eq type "LoadBalancer") .internal) .annotations`.
- **NOTES.txt**: prints how to view Pods, run `make ddl`, and query with the read-only account. Keep it aligned with `docs/operations.md`.
- **Lint / template / rollback**:

```bash
helm lint charts/clickhouse
helm lint charts/clickhouse -f charts/clickhouse/values-prod.yaml
helm template clickhouse charts/clickhouse -f charts/clickhouse/values-prod.yaml | grep -E "^kind:|^  name:"
helm history clickhouse -n lakehouse
helm rollback clickhouse -n lakehouse
helm get manifest clickhouse -n lakehouse | sed -n '1,80p'
```

### 4.11 ClickHouse Chart, File by File

**`server.yaml` (core)**:

- `replicas: mul shards replicas` → prod `2 × 2 = 4`.
- Startup command:

```bash
ORDINAL="${HOSTNAME##*-}"
export CH_SHARD="$((ORDINAL / ${CH_REPLICAS:-1}))"
export CH_REPLICA="$((ORDINAL % ${CH_REPLICAS:-1}))"
exec /entrypoint.sh clickhouse-server
```

combined with `<macros><shard from_env="CH_SHARD"/><replica from_env="CH_REPLICA"/><cluster>lakehouse</cluster></macros>` so Replicated engines and `ON CLUSTER` DDL expand the right macros.

**ordinal → (shard, replica) mapping** (`shards=2, replicas=2`):

```mermaid
flowchart LR
    O0["clickhouse-server-0<br/>ordinal 0 → shard 0 / replica 0"] --> S0["shard 0"]
    O1["clickhouse-server-1<br/>ordinal 1 → shard 0 / replica 1"] --> S0
    O2["clickhouse-server-2<br/>ordinal 2 → shard 1 / replica 0"] --> S1["shard 1"]
    O3["clickhouse-server-3<br/>ordinal 3 → shard 1 / replica 1"] --> S1
    S0 -->|"ReplicatedReplacingMergeTree<br/>coordinated by Keeper"| KQ["Keeper quorum<br/>at least 2/3 online"]
    S1 --> KQ
    KQ --> K1["clickhouse-keeper-0"]
    KQ --> K2["clickhouse-keeper-1"]
    KQ --> K3["clickhouse-keeper-2"]
```

- `config.xml`: `<listen_host>0.0.0.0</listen_host>`, `max_server_memory_usage_to_ram_ratio 0.8`, optional `<prometheus>` block (port 9363, `/metrics`, all collectors on), `<remote_servers>` generated with `until $shards`/`until $replicas` and `internal_replication=true` (write to one replica, Replicated engine syncs), `<zookeeper>` listing all Keepers on 9181, `<distributed_ddl><path>/clickhouse/task_queue/ddl</path></distributed_ddl>`.
- Env: `POD_NAME`, `CH_REPLICAS`, `CH_WRITER_PASSWORD` ← Secret key `password`, `CH_READER_PASSWORD` ← Secret key `reader_password`.
- Ports: 8123 (http), 9000 (native), 9009 (interserver), 9363 (metrics, when enabled).

**`keeper.yaml` + `configmap-keeper.yaml`**:

- `replicas: keeper.replicas` (dev 1, prod 3); headless Service ports 9181 (client) and 9234 (raft).
- One ConfigMap with per-Pod keys `clickhouse-keeper-<i>` selected by `subPathExpr: $(POD_NAME)`; `server_id = i+1`; `raft_configuration` lists all Keepers (`hostname:9234`); `tcp_port: 9181`; `operation_timeout_ms=10000`, `session_timeout_ms=30000`; data at `/var/lib/clickhouse/coordination/{log,snapshots}` on the `data` PVC.
- `podManagementPolicy: Parallel` lets 3 Keepers start together and form quorum.
- `automountServiceAccountToken: false`, probes on TCP 9181, hardened securityContext, `terminationGracePeriodSeconds: 60`.

**`serviceaccount.yaml`**:

```yaml
{{- if .Values.serviceAccount.create }}
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ include "clickhouse.serviceAccountName" . }}
  {{- if .Values.serviceAccount.gcpServiceAccount }}
  annotations:
    iam.gke.io/gcp-service-account: {{ .Values.serviceAccount.gcpServiceAccount }}
  {{- end }}
{{- end }}
```

The KSA name defaults to `clickhouse`, matching the Workload Identity member `serviceAccount:<project>.svc.id.goog[lakehouse/clickhouse]` in [iam.tf](../../../infra/iam.tf); `gcpServiceAccount` is injected by the Makefile via `--set`.

**`podmonitoring.yaml` (prod)**: `monitoring.googleapis.com/v1` `PodMonitoring` selecting server Pods, `endpoints: port 9363, interval 30s, path /metrics, timeout 10s`. Requires `monitoring_config { managed_prometheus { enabled = true } }` (`gke.tf` has it) and GKE Managed Collection CRDs.

### 4.12 Rolling Update, PDB, and Probe State Interaction

```mermaid
stateDiagram-v2
    [*] --> Pending: StatefulSet creates Pod
    Pending --> Starting: scheduled onto clickhouse pool
    Starting --> NotReady: container starts (probes ignored during initialDelay)
    NotReady --> Ready: readinessProbe succeeds (SELECT 1)
    Ready --> NotReady: readiness failures / config change triggers rebuild
    NotReady --> Starting: livenessProbe fails (failureThreshold=6) → container restart
    Ready --> Terminating: helm upgrade / rollout restart / node drain
    Terminating --> [*]: SIGTERM → graceful exit within 180s → PVC retained
    state "PDB minAvailable=2 (prod, 4 replicas)" as PDB
    Ready --> PDB: node eviction requests are constrained by the PDB
```

- Single-replica dev: any rebuild causes a brief outage; `helm upgrade --wait` waits for recovery; watch `kubectl -n lakehouse rollout status statefulset/clickhouse-server`.
- 4-replica prod: reverse-ordinal updates, one at a time; Keeper keeps quorum; `helm rollback` restores the old template and rolls again.

### 4.13 Helm Practice Checklist

1. **Layered values**: dev-safe defaults in `values.yaml`, differences only in `values-prod.yaml`; don't pass bulk config via `--set` (the Makefile passes only one SA annotation — appropriate).
2. **Bump chart version**: `version: 0.1.0` should increment (SemVer) when templates change for auditability via `helm history`; `appVersion: "26.3"` tracks the image tag.
3. **Rendering ≠ acceptance**: `helm template` validates YAML and templates only; CRDs (`PodMonitoring`), RBAC, webhooks (Binary Authorization) surface only with `--dry-run=server` or `--wait`.
4. **Rollback boundaries**: Helm rolls back managed objects only; StatefulSet PVCs are neither deleted nor rolled back (intentional data protection), so data schema changes cannot be undone by rollback.
5. **Config change rollouts**: only ConfigMaps have `checksum/config`; future Secret templates need the same or `kubectl rollout restart`.
6. **`NOTES.txt` is an ops entry point**: keep commands and secret names consistent with the environment.

### 4.14 Chapter 4 Self-Check

1. Why does the headless Service need `publishNotReadyAddresses: true`? (Answer: Keeper/ClickHouse must resolve not-yet-ready peers during formation.)
2. Why does `checksum/config` trigger a rolling restart? (Answer: rendered ConfigMap change → annotation hash change → Pod template change → StatefulSet rollout.)
3. With 4 server Pods across 2 shards × 2 replicas, is `minAvailable: 2` safe? (Answer: the safety line is one replica per shard; node drains happen one node at a time and topology spread limits co-location.)
4. With `readOnlyRootFilesystem: true`, what can ClickHouse still write? (Answer: only the mounted `data` PVC and the `logs`/`run`/`tmp` emptyDirs.)

---

## Chapter 5: IAM, Workload Identity & Secret Manager

### 5.1 GCP IAM Model Essentials

- **Members**: `user:`, `group:`, `serviceAccount:`, `domain:`, special groups (`allUsers`).
- **Roles**: permission sets. **Basic roles** (`roles/owner`, `roles/editor`, `roles/viewer`) are too coarse — the repo explicitly grants neither owner nor editor ([docs/security.md](../../security.md) §5). **Predefined roles** (e.g. `roles/dataflow.worker`) are the default least-privilege choice; **custom roles** when predefined ones remain too broad.
- **Bindings**: `member + role + resource`. The hierarchy is Organization → Folder → Project → resource (bucket, secret, service account); permissions inherit downward and narrow as you go deeper.
- **Terraform semantics** (critical difference):

| Resource | Semantics | When to use |
| --- | --- | --- |
| `google_project_iam_member` / `google_storage_bucket_iam_member` / `google_secret_manager_secret_iam_member` / `google_service_account_iam_member` | **Additive**: guarantees the member has the role, touches nobody else | Recommended; used everywhere in this repo |
| `google_project_iam_binding` | **Authoritative**: owns the role's full member list and removes others | Only when you are the sole manager of that role; never for shared roles |
| `google_project_iam_policy` | Full policy takeover (most dangerous) | Practically never |

### 5.2 The Six Service Accounts and Least-Privilege Review

The node pools (`node_config.service_account`), the workflow and runtime SAs in [orchestration.tf](../../../infra/orchestration.tf), and the Makefile's Dataflow `--service_account_email` and `--set serviceAccount.gcpServiceAccount` all reference the six SAs from [iam.tf](../../../infra/iam.tf):

| Service account (`account_id`) | Used by | Granted roles (scope) | Review notes |
| --- | --- | --- | --- |
| `lakehouse-nodes` | GKE nodes (both pools) | project: `logging.logWriter`, `monitoring.metricWriter`, `monitoring.viewer`, `stackdriver.resourceMetadata.writer`, `artifactregistry.reader` | Minimal. `monitoring.viewer` is arguably wider than nodes need; `artifactregistry.reader` is required to pull private images |
| `lakehouse-streaming` | Dataflow workers | project: `dataflow.worker`, `pubsub.subscriber`, `pubsub.viewer`; bucket: lake bucket `storage.objectAdmin`; secret: writer-password secret `secretmanager.secretAccessor` | Sound. Bucket-scoped objectAdmin does not include bucket IAM; the secret binding covers only the writer secret |
| `lakehouse-batch` | Dataproc Serverless | project: `dataproc.worker`, `biglake.editor`; bucket: lake bucket `storage.objectAdmin` | Sound. `biglake.editor` covers REST Catalog access incl. vended credentials |
| `lakehouse-orchestrator` | Cloud Workflows execution identity | project: `dataproc.editor`; bucket: lake bucket `storage.objectViewer`; SA: `iam.serviceAccountUser` on `lakehouse-batch` | Sound. `objectViewer` validates `mainPythonFileUri` at submission (code comment); `serviceAccountUser` runs the batch as `lakehouse-batch` |
| `lakehouse-scheduler` | Cloud Scheduler OAuth identity | project: `workflows.invoker`; SA: `iam.serviceAccountUser` on `lakehouse-orchestrator` | Sound. The Terraform deployer also needs actAs on the scheduler SA (Owner already implies it) |
| `lakehouse-clickhouse` | ClickHouse server Pods (Workload Identity) | bucket: lake bucket `storage.objectViewer`; SA: `roles/iam.workloadIdentityUser` for `serviceAccount:<project>.svc.id.goog[lakehouse/clickhouse]` | Read-only; could be dropped if ClickHouse never reads GCS directly |

**IAM review commands**:

```bash
gcloud projects get-iam-policy "$PROJECT_ID" --format=json \
  | jq '.bindings[] | select(.members[]? | contains("lakehouse-")) | {role, members}'
gcloud iam service-accounts get-iam-policy "lakehouse-clickhouse@${PROJECT_ID}.iam.gserviceaccount.com"
gcloud secrets get-iam-policy lakehouse-dev-clickhouse-password --project "$PROJECT_ID"
```

Review checklist: (1) any `owner/editor`? (2) any project-level `storage.objectAdmin` (should be bucket-level)? (3) humans with `actAs` on service accounts? (4) `allUsers` or overly broad secret bindings? (5) any user-managed SA keys? The repo creates no `google_service_account_key`; audit with `gcloud iam service-accounts keys list --iam-account=<sa> --managed-by=user` (expect none).

### 5.3 Workload Identity Flow

Workload Identity lets a KSA call Google APIs as a GSA **without downloading a JSON key**. Three ingredients in the repo:

1. Cluster-level: `workload_identity_config { workload_pool = "<project>.svc.id.goog" }` ([gke.tf](../../../infra/gke.tf)).
2. Node-pool-level: `workload_metadata_config { mode = "GKE_METADATA" }` (both pools).
3. Binding: `roles/iam.workloadIdentityUser` on the GSA for `serviceAccount:<project>.svc.id.goog[lakehouse/clickhouse]`; plus the KSA annotation `iam.gke.io/gcp-service-account: lakehouse-clickhouse@<project>.iam.gserviceaccount.com` (injected by the Makefile `--set`).

```mermaid
sequenceDiagram
    autonumber
    participant POD as ClickHouse Pod<br/>(KSA lakehouse/clickhouse)
    participant MDS as GKE Metadata Server<br/>(node DaemonSet intercepting 169.254.169.254)
    participant STS as GCP STS<br/>(securitytoken.googleapis.com)
    participant IAM as IAM Credentials API
    participant API as GCS / Google API

    POD->>MDS: GET metadata/.../identity?audience=...&format=full
    MDS->>MDS: verify request originates from that Pod's netns<br/>and read the Pod's serviceAccountName
    MDS-->>POD: signed KSA JWT (sub=system:serviceaccount:lakehouse:clickhouse)
    POD->>STS: token exchange (KSA JWT → GCP access token)
    STS->>IAM: check workloadIdentityUser binding (<project>.svc.id.goog[lakehouse/clickhouse] → GSA)
    IAM-->>STS: impersonation allowed
    STS-->>POD: short-lived access token (default 1 hour)
    POD->>API: Authorization: Bearer token
    API-->>POD: authorize via lakehouse-clickhouse IAM roles (e.g. storage.objectViewer)
```

**Key understanding and troubleshooting**:

- Application code is unchanged: Google client libraries or `curl` hit the metadata server `http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token` (with `Metadata-Flavor: Google`). With `GKE_METADATA`, Pods do not receive the node's token; only a KSA annotated with a GSA can obtain the GSA token.
- Common failures: wrong GSA email in the annotation; Terraform `clickhouse_namespace` mismatching the Helm `--namespace`; `serviceAccount.create=false`; renaming the KSA (the KSA name `clickhouse` is a literal in `iam.tf`, not driven by a variable); Workload Identity not enabled on the cluster.
- Verify with Lab 6: the Pod's metadata server returns `lakehouse-clickhouse@<project>.iam.gserviceaccount.com`.

### 5.4 The `actAs` Chain in Orchestration

```mermaid
flowchart LR
    SCH["Cloud Scheduler job<br/>lakehouse-env-daily-batch"] -->|"OAuth token = lakehouse-scheduler<br/>needs workflows.invoker"| WF["Cloud Workflows execution<br/>service_account = lakehouse-orchestrator"]
    SCH -.->|"SA-level iam.serviceAccountUser<br/>on lakehouse-orchestrator"| WF
    WF -->|"dataproc.editor<br/>batches.create"| DP["Dataproc batch<br/>environmentConfig.execution.serviceAccount = lakehouse-batch"]
    WF -.->|"SA-level iam.serviceAccountUser<br/>on lakehouse-batch"| DP
    DP -->|"dataproc.worker + biglake.editor + bucket objectAdmin"| GCS[("GCS bucket + BigLake Catalog")]
    WF -->|"bucket objectViewer (validates mainPythonFileUri)"| GCS
    DEP["Terraform deployer (Owner/custom)"] -.->|"actAs on scheduler SA to create the job"| SCH
```

- **`iam.serviceAccountUser` (actAs)** rule: any identity making a resource run as another SA needs actAs on that SA. There are three hops: deployer → scheduler SA; scheduler SA → orchestrator SA; orchestrator SA → batch SA.
- Least-privilege practice: restrict actAs with IAM Conditions at org level and prefer `google_service_account_iam_member` (SA-scoped) over project-wide grants — which is exactly what the repo does.

### 5.5 Secret Manager Design

[storage.tf](../../../infra/storage.tf) creates only **two empty secret containers**:

```hcl
resource "google_secret_manager_secret" "clickhouse_password" {
  project   = var.project_id
  secret_id = local.clickhouse_secret          # lakehouse-<env>-clickhouse-password
  replication { auto {} }                      # automatic multi-region replication
  labels = var.labels
  depends_on = [google_project_service.apis]
}
# clickhouse_reader_password is identical
```

- **Why passwords stay out of Terraform**: versions are generated by [bootstrap.sh](../../../scripts/bootstrap.sh) with Python `secrets.token_urlsafe(24)` and sent through `gcloud secrets versions add --data-file=-` (stdin), never touching tfvars, state, or shell history files.
- **Why `replication { auto {} }`**: Google keeps replicas across regions for availability; compliance setups can switch to `user_managed` replicas with CMEK.
- **Version model**: `versions add` increments versions; `versions access latest` reads the newest enabled one; `versions disable/destroy` retire old ones. Flow: add → verify → disable old → destroy after an observation period.
- **Access control**: only `lakehouse-streaming` holds `secretmanager.secretAccessor` on the **writer** secret; the reader secret is granted to no workload — only humans (ops/BI) read it.

### 5.6 Password Generation and Sync in `bootstrap.sh`

```bash
ensure_secret_version() {
  local secret_id="$1"
  if ! gcloud secrets versions access latest --secret "${secret_id}" --project "$PROJECT_ID" >/dev/null 2>&1; then
    python -c 'import secrets; print(secrets.token_urlsafe(24), end="")' | \
      gcloud secrets versions add "${secret_id}" --project "$PROJECT_ID" --data-file=-
  fi
}
```

- **Idempotent**: skips when a version exists, so re-running bootstrap never desynchronizes ClickHouse and Secret Manager.
- The pipe keeps the password in memory only (not in files or shell args; production could use a 600 temp file with `trap` cleanup).
- `make secrets` ([Makefile](../../../Makefile)) syncs Secret Manager into Kubernetes: ensures the namespace exists, reads both secrets, and creates/updates `clickhouse-credentials` with keys `password` and `reader_password` via `kubectl create secret ... --dry-run=client -o yaml | kubectl apply -f -`.
- This means the plaintext exists in the operator's shell and in etcd (GKE encrypts etcd at rest by default). Higher-assurance options: Secret Manager CSI driver / plugin mounts, or KMS-encrypted etcd.
- `make helm-install` depends on `secrets`, so every install/upgrade first refreshes the Kubernetes Secret.

### 5.7 Secret Rotation Procedure (from docs/operations.md §5)

```mermaid
sequenceDiagram
    autonumber
    participant OPS as Operator
    participant SM as Secret Manager
    participant K8S as Kubernetes Secret
    participant CH as ClickHouse StatefulSet
    participant DF as Dataflow job

    OPS->>SM: versions add (new random password; old version kept)
    OPS->>K8S: make secrets (sync clickhouse-credentials)
    OPS->>CH: kubectl rollout restart statefulset/clickhouse-server
    CH->>CH: reverse-ordinal rollout; new Pods pass SELECT 1 probe with new password
    OPS->>DF: drain old job + make stream-deploy (new workers read latest secret)
    OPS->>SM: after verification, versions disable the old version (rollback still possible)
```

```bash
python -c 'import secrets; print(secrets.token_urlsafe(24), end="")' | \
  gcloud secrets versions add lakehouse-${ENVIRONMENT}-clickhouse-password --data-file=-
make secrets
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse rollout status statefulset/clickhouse-server
gcloud dataflow jobs drain <JOB_ID> --region="$REGION" && make stream-deploy
gcloud secrets versions disable <OLD_VERSION> --secret=lakehouse-${ENVIRONMENT}-clickhouse-password
```

- **Reader only**: add a version, `make secrets`, restart `statefulset/clickhouse-server`; Dataflow is unaffected.
- **Order matters**: Dataflow must not switch before ClickHouse accepts the new password. The readiness probe authenticates with the writer password; if only the K8s Secret changed but ClickHouse hasn't reloaded, probes fail and the rollout stalls — a safe failure that surfaces the problem. The chart has no hot-reload watch on `users.d`, so restart is required.
- **Tabletop drill**: record `helm history` and `gcloud secrets versions list` before rotating; after rotating verify `SELECT 1`, the Dataflow job state, and `system.replicas.is_readonly=0`.

### 5.8 No Static Keys, CMEK and VPC-SC Extensions

- **No static keys**: the repo contains no `google_service_account_key`; all runtime identities are SA bindings (nodes/Dataflow/Dataproc/Workflows/Scheduler) or Workload Identity (ClickHouse).
- **CMEK** ([docs/security.md](../../security.md) §6): Cloud KMS keys for the GCS bucket (`encryption { default_kms_key_name }`), Secret Manager (`replication { user_managed { ... customer_managed_encryption } }`), GKE node boot disks (`boot_disk_kms_key`), and ClickHouse PVCs (custom StorageClass with `kmsKeyName`). Grant `roles/cloudkms.cryptoKeyEncrypterDecrypter` to the GCS/Compute service agents; keep key rings in-region, rotate keys, and never disable a key still in use.
- **VPC Service Controls**: put GCS, BigLake, Pub/Sub, Dataflow, and Artifact Registry inside one **service perimeter** to block data exfiltration (e.g. copying objects to a project outside the perimeter). Requires Access Context Manager access levels; Dataflow/Dataproc must run inside with correct SAs and `restricted_services`; remember dependencies such as Logging and Artifact Registry. The repo's ILB/in-VPC design fits naturally because the data plane never leaves the VPC.
- **Organization Policy / IAM Conditions** (optional): forbid SA key creation (`constraints/iam.disableServiceAccountKeyCreation`), restrict external IPs (`constraints/compute.vmExternalIpAccess`), and scope actAs grants.

---

## Chapter 6: GCS Lakehouse Storage

### 6.1 Bucket Configuration and Rationale

```hcl
resource "google_storage_bucket" "lake" {
  name                        = local.bucket_name           # <project>-lakehouse-<env>
  location                    = var.region                 # asia-east1 (regional bucket)
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true                       # IAM only, no ACLs
  public_access_prevention    = "enforced"                 # rejects public access even if granted
  force_destroy               = false                      # destroy errors on non-empty buckets
  versioning { enabled = true }
  labels = var.labels                                      # app=lakehouse
  # + 4 lifecycle_rule blocks (see 6.3)
}
```

| Setting | Why | Production effect |
| --- | --- | --- |
| `uniform_bucket_level_access = true` | IAM-only access, object ACLs disabled; prevents "make one object public" | Pairs with bucket-level IAM (streaming/batch admin, orchestrator/clickhouse viewer) |
| `public_access_prevention = "enforced"` | Hard stop against public exposure, even with `allUsers` bindings | Data cannot be published publicly (matches the internal lakehouse scope) |
| `versioning { enabled = true }` | Recover deleted/overwritten objects by generation | Old versions cost money; controlled by lifecycle rule 4 |
| `force_destroy = false` | Terraform will not empty/delete the bucket | `make tf-destroy` fails at the bucket, forcing a human decision |
| `location = var.region` | Same region as GKE, Dataflow, Dataproc | Lowest latency and no cross-region transfer; a single-zone GKE still sits in the same region |
| `storage_class = "STANDARD"` | Hot default; lifecycle cools later | Low latency for fresh data |

### 6.2 Object Layout and Prefix Responsibilities

| Prefix | Writer | Content | Lifecycle / retention |
| --- | --- | --- | --- |
| `bronze/events/` | Dataflow (60s Parquet windows) | Raw events (partitioned by `event_type`/window, Zstd Parquet) | Nearline at 30d, Coldline at 90d; source of truth |
| `lakehouse/` | Dataproc (Iceberg writes) | Iceberg `silver.events` data files, manifests, metadata (catalog `--default-location gs://<bucket>/lakehouse`) | Maintained by `expire_snapshots` (7 days / last 5 snapshots) |
| `temp/` | Dataflow (streaming/staging), ad-hoc ops | Temporary files | Deleted after 7 days (`matches_prefix = ["temp/"]`, `age = 7`) |
| `deadletter/events/` | Dataflow (parse failures) | Unparseable or oversized messages | No automatic rule; ops inspect and clean; consider adding retention later |
| `pipelines/` | `bootstrap.sh` / `make publish-batch` | `bronze_to_iceberg.py`, `iceberg_maintenance.py` | Small files, no rule; read on demand by Dataproc |

**Partitioning and file-size considerations**:

- Bronze files are named per time window; batch uses `--lookback-hours=24` to read objects modified in the last 24h (raise for late upstream data). Window granularity (60s) vs file size is a tradeoff: smaller → many small files (list/metadata overhead); larger → more latency and higher retry cost. `docs/operations.md` §6 says to keep the default window and let weekly maintenance compact silver files; if bronze file count hurts batch, increase `--bronze_window_seconds` (requires updating the Dataflow job).
- The Iceberg `warehouse` is a virtual URI (`bl://projects/<project>/catalogs/<catalog_id>`) while physical files land under the catalog's default location `gs://<bucket>/lakehouse`; metadata is hosted by BigLake Metastore — **no self-managed HMS or Postgres**.

### 6.3 Lifecycle Rules and State Transitions

| # | Condition | Action | Purpose |
| --- | --- | --- | --- |
| 1 | `age = 30` and `matches_prefix = ["bronze/"]` | `SetStorageClass` → `NEARLINE` | Cheaper storage for month-old data |
| 2 | `age = 90` and `matches_prefix = ["bronze/"]` | `SetStorageClass` → `COLDLINE` | Even cheaper for older data |
| 3 | `age = 7` and `matches_prefix = ["temp/"]` | `Delete` | Clean Dataflow temp/staging |
| 4 | `num_newer_versions = 3` and `with_state = "ARCHIVED"` | `Delete` | Keep only the 3 newest noncurrent versions |

```mermaid
stateDiagram-v2
    [*] --> Standard: object written (bronze/ or temp/)
    Standard --> Nearline: age ≥ 30 and prefix bronze/ (rule 1)
    Nearline --> Coldline: age ≥ 90 and prefix bronze/ (rule 2)
    Standard --> Deleted: age ≥ 7 and prefix temp/ (rule 3)
    Standard --> Archived: object overwritten/deleted (versioning creates old version)
    Archived --> Deleted: ≥3 newer noncurrent versions exist (rule 4)
    Coldline --> [*]: bucket deletion (requires manual emptying)
```

**Cost traps to understand**:

- Nearline has a 30-day minimum storage duration and Coldline 90 days: deleting/overwriting earlier incurs early-deletion charges. Rule 4 can therefore add small charges on cold noncurrent versions.
- Class transitions incur a Class A operation charge; Nearline/Coldline reads incur retrieval charges. Cooling frequently-read data saves storage but costs more on read. Bronze is only re-read on recompute/audit, so cooling is a great fit.
- Versioning bills every overwrite. Dataflow writes new objects per window (no overwrite), but `pipelines/` republishes and Iceberg rewrites `metadata.json` on every commit, creating noncurrent versions — rule 4 exists mainly to cap that.
- Lifecycle actions are evaluated daily and typically apply within 24–48 hours, not instantly.

### 6.4 Storage Classes and Cost Decisions

| Class | Minimum duration | Fits | Notes |
| --- | --- | --- | --- |
| STANDARD | none | hot data, today's bronze, current Iceberg snapshots | no retrieval fee, lowest latency |
| NEARLINE | 30 days | monthly backups, bronze older than 30d | retrieval fee |
| COLDLINE | 90 days | quarterly/yearly retention | retrieval fee, lower SLA latency |
| ARCHIVE | 365 days | compliance archive (not used here) | lowest price, slowest retrieval |

- GCS bills **storage (GiB-month)** + **operations (Class A: writes/lists; Class B: reads)** + **network egress** (in-region GCE→GCS is internal, usually free; cross-region is not).
- Lifecycle reduces storage cost, not list/read operation cost. Batch lists `bronze/events` on every run — with hundreds of thousands of objects, list latency and Class A operations become a bottleneck. Mitigate with date-based prefixes (`bronze/events/dt=YYYY-MM-DD/...`) or fewer, larger files (the exact layout is owned by the streaming pipeline).
- Request rates scale with prefix fan-out; the repo's volumes are far below GCS guidance, but Iceberg commits concentrate metadata updates on one prefix, so optimistic concurrency retries matter.

### 6.5 Data Protection: Versioning, Soft Delete, CMEK

- Versioning + rule 4 gives "recoverable deletes without unbounded old-version growth":

```bash
gcloud storage ls --versions gs://$BUCKET/bronze/events/ | head -20
gcloud storage cp "gs://$BUCKET/bronze/events/<object>#<generation>" gs://$BUCKET/bronze/events/<object>
```

- **Soft delete**: buckets have a 7-day soft-delete window by default (deleted/overwritten objects are recoverable and cannot be permanently removed during the window); configurable via the bucket `soft_delete_policy` (`retention_duration`). It complements versioning: soft delete protects against immediate deletion; versioning preserves prior generations. Soft-deleted objects are still billed. Terraform exposes `soft_delete_policy`; the repo leaves the default.
- **Retention policy / object lock (WORM)**: for tamper-proof audit data, use a bucket `retention_policy` or per-object retention — irreversible and costly; use a dedicated bucket, never the main lake bucket.
- **CMEK**: `encryption { default_kms_key_name = ... }` encrypts objects with a customer-managed KMS key (grant the GCS service agent). If the key is disabled/destroyed, data becomes unreadable — include key lifecycle in DR.

### 6.6 Pipeline IAM Roles on the Bucket

| Identity | Bucket-level role | Rationale |
| --- | --- | --- |
| `lakehouse-streaming` | `roles/storage.objectAdmin` | Read/write bronze, deadletter, temp |
| `lakehouse-batch` | `roles/storage.objectAdmin` | Read/write `lakehouse/` Iceberg files, read bronze |
| `lakehouse-orchestrator` | `roles/storage.objectViewer` | Validate `mainPythonFileUri` readability at submission |
| `lakehouse-clickhouse` | `roles/storage.objectViewer` | Read-only (GCS reads/replay if needed) |
| `lakehouse-nodes` | none | Nodes never touch data |

`storage.objectAdmin` includes object create/get/list/delete/update but **not** bucket IAM or configuration (`storage.admin` does) — data plane writable, control plane not. Splitting into `objectCreator` + `objectViewer` is possible but Iceberg compaction/expiry needs delete, so batch keeping admin is a reasonable tradeoff.

### 6.7 Backup, Recovery, and Drills

```mermaid
flowchart TB
    START["Data incident detected"] --> Q1{"Incident type?"}
    Q1 -->|"GCS object deleted/overwritten"| R1["List old generations"] --> R2["gcloud storage cp with #generation"]
    Q1 -->|"Wrong Iceberg data"| R3["Iceberg time travel<br/>SELECT ... VERSION AS OF snapshot"] --> R4{"Snapshot correct?"}
    R4 -->|"yes"| R5["CALL rollback_to_snapshot (if catalog supports)<br/>otherwise rebuild from snapshot"]
    R4 -->|"no"| R6["Re-run bronze_to_iceberg.py from bronze<br/>with a larger --lookback-hours"]
    Q1 -->|"ClickHouse node/PVC lost"| R7["Multi-replica: delete bad PVC + restart Pod, replica syncs<br/>Single-replica: replay from bronze"]
    Q1 -->|"Terraform state corrupted"| R8["Restore an older generation from the state bucket"]
```

- **Source-of-truth principle**: bronze and Iceberg in GCS are the truth; ClickHouse is rebuildable from bronze (`docs/operations.md` §3). "Backup" therefore means GCS versioning + Iceberg snapshot retention, not ClickHouse disk snapshots.
- **Quarterly drills**: restore a deleted bronze object from an old generation; query a historical Iceberg snapshot with `VERSION AS OF`; delete a ClickHouse Pod in dev and watch recovery; restore an older Terraform state generation into a scratch directory and run `init` + `plan`. Record RTO and success rate.

### 6.8 Chapter 6 Self-Check

1. Difference between `public_access_prevention = "enforced"` and UBLA? (Answer: UBLA is the access-control model (IAM only, no ACLs); PAP is the top-down switch that disables public access.)
2. Why delete `temp/` at 7 days but only cool `bronze/`? (Answer: temp is rebuildable scratch; bronze is the source of truth for recompute and audit.)
3. Why limit noncurrent versions in rule 4? (Answer: versioning bills every overwrite; keeping 3 balances recovery and cost.)
4. What extra charge appears when reading cooled `bronze/`? (Answer: retrieval fees per amount read.)

---

## Chapter 7: Observability & SRE

### 7.1 Where the Three Signals Live

| Signal | Carrier | Repo configuration | Use |
| --- | --- | --- | --- |
| Metrics | Cloud Monitoring built-in metrics (Pub/Sub, GKE, Dataflow, Dataproc) + GMP custom metrics (ClickHouse) | Two alert policies in [monitoring.tf](../../../infra/monitoring.tf); `podmonitoring.yaml` + `managed_prometheus` in `gke.tf` | Alerts, dashboards, capacity trends |
| Logs | Cloud Logging (`k8s_container`, `dataflow_step`, `dataproc_batch`, `workflows.googleapis.com`, ...) | No extra config (GKE/Dataflow/Dataproc write by default); node SA has `logging.logWriter` | Troubleshooting, audit |
| Traces | Cloud Trace (optional) | Not wired in the repo | End-to-end latency analysis (future) |

**Pitfall**: node and Pod stdout/stderr land in `k8s_container` logs automatically; ClickHouse's `system.query_log` table is application-level SQL history and is separate from Cloud Logging. Cloud Logging retains 30 days by default (`_Default` bucket); longer audit retention needs a Log Router sink to a dedicated bucket or BigQuery.

### 7.2 The Two Alert Policies

| Alert `display_name` | Filter / threshold / duration | Notification | Runbook |
| --- | --- | --- | --- |
| `lakehouse-<env>: events DLQ has messages` | `resource.type="pubsub_subscription"` and `subscription_id="lakehouse-<env>-events-dlq-sub"` and `num_undelivered_messages` **> 0**, `duration=0s`, 60s `ALIGN_MAX` | `var.alert_notification_channel_ids` | [docs/operations.md](../../operations.md) §7.1 |
| `lakehouse-<env>: stream subscription backlog high` | same resource type, `subscription_id="lakehouse-<env>-events-stream"`, `num_undelivered_messages` **> `stream_backlog_alert_threshold` (default 10000)**, `duration=300s` | same | §7.4 |

- `combiner = "OR"` with a single condition is a template habit; it matters only with multiple conditions.
- `documentation.content` embeds handling hints (Chinese markdown) visible directly in notifications — "alert as runbook entry point".
- **`alert_notification_channel_ids` defaults to `[]`**: policies exist in Monitoring but **send nothing**. Production must create Notification Channels and put their `projects/<p>/notificationChannels/<id>` into `terraform.tfvars`.
- These two alerts cover ingestion health only. ClickHouse metrics are exported via GMP but have **no alert policies** — the highest-value enhancement (metric list in 7.4).
- `duration=0s` for DLQ means "alert on first message" (dead letters should always be zero); `duration=300s` for backlog avoids spikes.

### 7.3 Cloud Logging Query Cheat Sheet

```bash
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse"' --limit=50
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse" AND resource.labels.container_name="clickhouse"' --limit=20
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50
gcloud logging read 'resource.type="workflows.googleapis.com/Workflow" AND resource.labels.workflow_id="lakehouse-dev-spark-batch"' --limit=20
```

- LQL building blocks: `resource.type`, `resource.labels.*`, `severity>=ERROR`, free text; time via `--freshness=1h` or `timestamp>="..."`. Validate a filter in Logs Explorer before turning it into an alert or log-based metric.

### 7.4 GKE Managed Prometheus and ClickHouse Metrics

Path: `gke.tf` `monitoring_config { managed_prometheus { enabled = true } }` → GMP runs in **Managed Collection** mode → reads `PodMonitoring` (created by the prod overlay: `port: 9363`, `path: /metrics`, `interval: 30s`, `timeout: 10s`) → scrapes ClickHouse `/metrics` (the `<prometheus>` block in `configmap-server.yaml` enables metrics, asynchronous_metrics, events, errors, histograms) → samples stored in Cloud Monitoring under resource type `prometheus_target`, metric names like `prometheus.googleapis.com/ClickHouseMetrics_Query/gauge` (confirm via Metrics Explorer autocomplete).

| Metric (Prometheus name) | Meaning | Suggested alert / dashboard |
| --- | --- | --- |
| `ClickHouseProfileEvents_FailedInsertQuery` | failed INSERT count | rate > 0 alert (write path broken) |
| `ClickHouseProfileEvents_FailedSelectQuery` | failed SELECT count | rate > 0 alert (query/permission/timeout) |
| `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay` | max replication delay (seconds) | sustained > 60s alert (replication stuck / Keeper issue) |
| `ClickHouseAsyncMetrics_MaxPartCountForPartition` | max parts per partition | sustained > 300 → investigate merges |
| `ClickHouseMetrics_Query` | concurrent queries | compare with `max_concurrent_queries` |

- Verify scraping: `kubectl -n lakehouse exec clickhouse-server-0 -- curl -s localhost:9363/metrics | grep -E 'FailedInsertQuery|ReplicasMaxAbsoluteDelay'`. In dev, the curl works (container exposes metrics) while PodMonitoring is off — proving that **"app exposes" and "platform scrapes" are two separate switches**.
- Keeper has no `/metrics`; health is inferred from the TCP 9181 probes and `system.replicas.is_readonly`. Enhancement: enable Keeper metrics or poll `system.zookeeper`.

### 7.5 Observability Pipeline and Alert-to-Runbook Loop

```mermaid
flowchart LR
    subgraph WORKLOAD["Workloads"]
        CH["ClickHouse :9363/metrics"]
        DF["Dataflow (built-in metrics + logs)"]
        PS["Pub/Sub (num_undelivered_messages)"]
        K8S["GKE system metrics / k8s_container logs"]
    end
    PM["PodMonitoring (prod)"] --> GMP["GMP Managed Collection"]
    CH --> PM
    GMP --> CM["Cloud Monitoring"]
    DF --> CM
    PS --> CM
    K8S --> CL["Cloud Logging"]
    DF --> CL
    CM --> POL["Alert Policies<br/>dlq_backlog / stream_backlog / (future) ClickHouse metrics"]
    POL --> CHN["Notification Channels<br/>alert_notification_channel_ids"]
    CHN --> ONCALL["On-call / email / PagerDuty"]
    ONCALL --> RB["docs/operations.md §7<br/>7.1 DLQ / 7.2 CH / 7.3 Dataflow / 7.4 backlog / 7.5 batch"]
    CL --> RB
```

### 7.6 SLI / SLO Design for the Lakehouse

| SLI | Definition / measurement | Starting SLO (example) | Related signals |
| --- | --- | --- | --- |
| **Freshness** | Event latency from `ts`/publish to queryable: Pub/Sub `oldest_unacked_message_age`, Dataflow System Lag, ClickHouse `max(ts)` | 99% of minute windows < 30s (tune per business) | `stream_backlog`, System Lag dashboard |
| **Serving availability** | Success rate of black-box `SELECT 1` through the ILB, or `1 - FailedSelectQuery ratio` | 99.9% monthly | GMP `FailedSelectQuery`, ILB health |
| **Integrity (zero DLQ)** | DLQ subscription `num_undelivered_messages == 0` and no new `deadletter/events/` objects | 100% (any dead letter is an event) | `dlq_backlog` |
| **Batch timeliness** | Daily `lakehouse-<env>-spark-batch` succeeds before 04:00 UTC (`gcloud workflows executions list`) | 99% of days | Workflow execution status, Dataproc batches |
| **Replication health** | Sampled max of `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay` | p99 < 60s | GMP (alert to be added) |
| **Cost efficiency** (optional) | Monthly bill / event count | month-over-month change < 20% | Budget alerts |

**Error budget**: at 99.9% monthly availability the budget is ~43 minutes. Consume > 50% → freeze non-urgent changes; > 100% → incident review and reliability work first. Freshness SLO budgets must reflect business tolerance (live dashboard vs offline reporting).

### 7.7 Capacity Planning

- **GKE**: `kubectl top nodes`, `kubectl -n lakehouse top pods`, GMP CPU/memory request utilization; watch whether the clickhouse pool hits `max_nodes` (new Pods then stay Pending).
- **ClickHouse**: `system.parts` per partition, `system.disks` usage (500Gi PVCs), `system.query_log` slow queries; 90-day TTL means steady-state disk ≈ daily ingest × 90 plus merge headroom (≥ 1.3×) — size `server.storage` and expansion from that.
- **Pub/Sub**: `num_undelivered_messages`, `oldest_unacked_message_age`; 7-day retention; size `STREAM_MAX_WORKERS` for bursts.
- **Dataflow**: System Lag, worker count (cap `STREAM_MAX_WORKERS=2` n1-standard-2, 30GB disk), `ClickHouseWriter` errors.
- **Dataproc**: files scanned per daily batch (lookback 24h × 60s windows × shards) and DCU usage; larger `batch_lookback_hours` scans more.
- **GCS**: `gcloud storage du -s gs://$BUCKET/bronze/events` trend vs lifecycle cooling ratio.
- **Keeper**: 3 replicas × 20Gi prod hold coordination logs/snapshots; watch `coordination/log` growth.

### 7.8 Chapter 7 Self-Check

1. Why do configured alert policies send nothing? (Answer: `alert_notification_channel_ids` defaults to empty; create a channel and add its ID.)
2. How do `server.metrics.enabled` and PodMonitoring relate? (Answer: the former exposes metrics on 9363; the latter makes GMP scrape them. Dev exposes only; prod enables both.)
3. How do you prove the daily batch succeeded? (Answer: a workflow execution in SUCCEEDED state with a timestamp before 04:00 UTC; failures are FAILED with the raised Dataproc error.)

---

## Chapter 8: Artifact Registry & Supply-Chain Security

### 8.1 Private Registry and Vulnerability Scanning

```hcl
resource "google_artifact_registry_repository" "images" {
  project       = var.project_id
  location      = var.region
  repository_id = "lakehouse"
  format        = "DOCKER"
  mode          = "STANDARD_REPOSITORY"
  labels        = var.labels
}
```

- The `artifact_registry_repository` output is `<region>-docker.pkg.dev/<project>/lakehouse` (`$REPO`).
- Enabled scanning APIs ([main.tf](../../../infra/main.tf)): `containerscanning.googleapis.com`, `containeranalysis.googleapis.com`. Artifact Analysis automatically scans pushed images (OS packages and language packages); view results in the console or via `gcloud artifacts docker images list --show-occurrences`.
- Reference mirror-and-scan commands ([docs/security.md](../../security.md) §2.1, requires Docker and internet):

```bash
docker pull clickhouse/clickhouse-server:26.3
docker tag  clickhouse/clickhouse-server:26.3 ${REPO}/clickhouse-server:26.3
docker push ${REPO}/clickhouse-server:26.3
gcloud artifacts docker images scan ${REPO}/clickhouse-server:26.3 --location=${REGION} --format=json
```

- After passing, repoint `image.repository` in `values.yaml` to `${REPO}/clickhouse-server` with the scanned digest. Pulling from the private registry uses `lakehouse-nodes`' `roles/artifactregistry.reader` (already granted) over PGA, with no NAT usage.

### 8.2 The Four Supply-Chain Gates

```mermaid
flowchart LR
    UP["Upstream official images<br/>clickhouse/clickhouse-server:26.3<br/>clickhouse/clickhouse-keeper:26.3"] -->|"docker pull/tag/push or mirroring"| AR["Artifact Registry<br/>${REPO}"]
    UP --> PIN["make pin-images<br/>scripts/pin-images.py"]
    PIN -->|"resolve manifest digest and write back"| V["charts/clickhouse/values.yaml<br/>digest: sha256:..."]
    V --> GATE{"scripts/check-images.py"}
    GATE -->|"default: ban :latest / empty tags; WARN on empty digest"| PASS1["pass (dev usable)"]
    GATE -->|"REQUIRE_DIGEST=1: empty digest is ERROR exit 1"| PASS2["strict gate (production release)"]
    AR --> GATE
    GATE --> HELM["helm upgrade --install<br/>image reference repo:tag@digest"]
    HELM -->|"optional: enable_binary_authorization=true"| BA["Binary Authorization<br/>attested images only"]
    BA --> POD["GKE creates Pods"]
```

| Gate | Where | Checks | On failure |
| --- | --- | --- | --- |
| 1. Tag policy | `check-images.py` default | explicit tag, never `latest` | `exit 1` |
| 2. Digest pinning | `check-images.py` + `REQUIRE_DIGEST=1` | digest must not be empty | WARN by default; `exit 1` in strict mode |
| 3. Vulnerability scan | Artifact Analysis (cloud) | high/critical CVEs | process blocks release ("only digests without high/critical" per security doc) |
| 4. Deploy attestation | Binary Authorization (optional, off by default) | attestation required | Pod creation rejected |
| 5. Dependency CVE | CI `pip-audit` | known CVEs in `apache-beam[gcp]==2.78.0`, `clickhouse-connect==1.14.0` | CI fails |

### 8.3 How `pin-images.py` Works and Its Limits

- **What it does**: stdlib `urllib` requests a pull token from `https://auth.docker.io/token`, then `GET https://registry-1.docker.io/v2/<repository>/manifests/<tag>` with `Accept` covering OCI index, Docker manifest list and manifest v2 (preferring the **multi-arch manifest list digest**); reads `Docker-Content-Digest` (fallback: sha256 of the body); regex-scans values lines (`repository:`, `tag:`, `digest:`) and rewrites `digest: "sha256:..."` only for `clickhouse/*` repositories.
- **Idempotent**: lines that already have a digest are skipped (`digest = current or resolve_digest(...)`), so it is safe to rerun locally or in CI.
- **Limits**: Docker Hub `clickhouse/*` only; a repository pointing at Artifact Registry (contains `/` and not starting with `clickhouse/`) prints `skip non Docker Hub image` and is left alone. After migrating to AR, extend the script (e.g. `gcloud artifacts docker images describe ... --format="value(image_summary.digest)"`) or use immutable tags in AR.
- `make pin-images` runs `python scripts/pin-images.py charts/clickhouse/values.yaml` and needs internet access to Docker Hub (or `HTTPS_PROXY`).

### 8.4 `check-images.py` and `REQUIRE_DIGEST`

- **Default mode** (current CI): `python scripts/check-images.py charts/clickhouse/values.yaml`; unpinned digests print `WARN clickhouse/clickhouse-server:26.3 has no digest pinned (run: make pin-images)` then `image checks passed`, exit 0.
- **Strict mode**: `REQUIRE_DIGEST=1 python scripts/check-images.py charts/clickhouse/values.yaml`; unpinned digests are `ERROR ... exit 1`. The CI comment says: after `make pin-images` and committing digests, set the `REQUIRE_DIGEST=1` repository variable for the strict gate.
- Regex caveats: `tag` lines must match `^\s*tag:\s*"?([^"\s]*)"?\s*$` — keep `tag: "26.3"` clean (no trailing comments). `repository:` need not be quoted; `digest:` must be double-quoted (`^\s*digest:\s*"([^"]*)"\s*$`), so always write `digest: "sha256:..."`.

### 8.5 Dependency and Code Supply Chain

- **Streaming deps**: pinned in `pipelines/streaming/requirements.txt`; CI fails on `pip-audit -r pipelines/streaming/requirements.txt`; upgrade flow: bump versions → unit tests → PR → CI → `make stream-update` canary.
- **Hash-pinned locks (evolution)**: `pip-compile --generate-hashes` prevents "same name, same version, different content" tampering; validate Dataflow's compatibility with hashed requirements files first.
- **PySpark/Iceberg**: only official `iceberg-spark-runtime` and `iceberg-gcp-bundle`; versions live in `infra/variables.tf` (`iceberg_spark_runtime`, `iceberg_gcp_bundle`) and the Makefile `WORKFLOW_PROPERTIES` — **keep both in sync** (README lists this as a known limitation; `dataproc_runtime_version` and the runtime coordinate must match).
- **SBOM (evolution)**: Artifact Analysis can generate SBOMs; export with `gcloud artifacts sbom export` for compliance archives. With official base images, prioritize upstream CVEs and digest pinning.
- **Unit tests**: 24 Python tests cover transform boundaries and script gates (`make test`), always run in CI.

### 8.6 CI Pipeline (`.github/workflows/ci.yml`)

```mermaid
flowchart LR
    T["Trigger: push / pull_request"] --> J["job: validate (ubuntu-latest)<br/>permissions: contents: read"]
    J --> S1["checkout@v4 + setup-python@v5 (3.12)<br/>+ hashicorp/setup-terraform@v3 (1.14.3) + azure/setup-helm@v4"]
    S1 --> S2["python -m unittest discover -s tests -v"]
    S2 --> S3["pip install pip-audit<br/>pip-audit -r pipelines/streaming/requirements.txt"]
    S3 --> S4["terraform fmt -check -recursive infra"]
    S4 --> S5["terraform -chdir=infra init -backend=false -input=false<br/>terraform -chdir=infra validate -no-color"]
    S5 --> S6["helm lint (default + prod)"]
    S6 --> S7["helm template (default + prod) > /dev/null"]
    S7 --> S8["python scripts/check-images.py charts/clickhouse/values.yaml"]
    S8 --> OK["all green"]
```

- The pipeline has **no deploy step** and no GCP credentials: `terraform init -backend=false` never reads remote state; everything is static and reproducible locally (`make test`, `make lint`, `make cve`).
- Ordering goes fast-to-slow (tests → CVE → fmt → validate → helm → image check); any failing step stops the job.

### 8.7 Hardening GitHub Actions (Current State → Production)

| Risk | Current | Hardening |
| --- | --- | --- |
| Action tampering (tags move) | `actions/checkout@v4`, `azure/setup-helm@v4` etc. use major tags | **Pin to full commit SHAs** (`uses: actions/checkout@<40-char sha> # v4.x.y`), update via Dependabot |
| Excess token scope | Top-level `permissions: contents: read` | Keep minimal; deploy jobs get `id-token: write` (OIDC) only, never `contents: write` |
| Long-lived cloud credentials | No cloud deploy | For deploy jobs use **Workload Identity Federation** (`google-github-actions/auth`), never SA JSON keys in Secrets |
| Unreviewed production deploys | None | GitHub Environments with required reviewers/timers and branch protection |
| Auto-merged dependency PRs | None | Dependabot + branch protection + CODEOWNERS (security.md §2.4 requires Code Owner review for dependency/chart changes) |
| Untrusted PRs reaching secrets | No secrets | Never attach secrets to `pull_request_target`; fork PRs get no secrets by default |

### 8.8 Security Controls Checklist (aligned with [docs/security.md](../../security.md) §7)

| Control | Repo implementation | Pre-launch check |
| --- | --- | --- |
| Non-root / read-only root / drop ALL / seccomp | Chart `securityContext` (4.7) | Inspect `kubectl get pod -o yaml` |
| Default user loopback-only | `users-default.xml` `replace="replace"` | `--user default` from another Pod must fail |
| Writer/reader separation | `lakehouse` (write) / `reader` (readonly profile) | BI gets only the reader password |
| Minimal network exposure | Private nodes + ILB + NetworkPolicy + `loadBalancerSourceRanges` (prod) | `allowedCidr` matches real sources |
| No static keys | No SA keys; WI for ClickHouse | `gcloud iam service-accounts keys list` |
| Secrets out of Git/state | Versions injected by bootstrap; no plaintext in values | `git grep -i password` only shows names |
| Immutable, scanned images | Digest pinning, AR, Artifact Analysis | `REQUIRE_DIGEST=1` passes |
| Deletion protection | prod `deletion_protection=true`; bucket `force_destroy=false` | Review tfvars |
| Control-plane narrowing | `master_authorized_cidrs` tightened | `gcloud container clusters describe` |
| Audit & alerting | Alert policies + channels; optionally enable Data Access audit logs | `alert_notification_channel_ids` non-empty |

### 8.9 Chapter 8 Self-Check

1. Tag is already fixed at `26.3` — why pin a digest? (Answer: tags are mutable; digests are content-addressed and immutable, so deployed bytes equal scanned bytes.)
2. What happens if `REQUIRE_DIGEST=1` is unset in CI? (Answer: empty digests only WARN and do not fail — the initial `digest: ""` is a valid dev state.)
3. Why does the gate require double quotes on `digest:`? (Answer: `DIGEST_RE` is `^\s*digest:\s*"([^"]*)"\s*$`; unquoted digests are not detected and strict mode would silently miss them.)

---

## Chapter 9: Cost & FinOps

> This chapter avoids concrete unit prices (they vary by region, SKU, and contract). It covers **billing dimensions + drivers + in-repo levers**. Use the Google Cloud Pricing Calculator with current `asia-east1` prices for budgets.

### 9.1 Billing Elements Overview

| Service | Billing dimension | Driver in this repo | In-repo levers |
| --- | --- | --- | --- |
| GKE cluster fee | Per cluster-hour (regional clusters scale by zones) | One zonal cluster | Zonal by design (`variables.tf` comment: saves one control-plane fee and node replicas) |
| GKE nodes (Compute Engine) | vCPU/memory/disk per second | general pool (Spot) 1–3 × e2-standard-2; clickhouse pool (on-demand) 1–3 × n2-standard-4 | `general_spot=true`; ClickHouse non-Spot; min=1 in dev |
| Persistent disks | GiB-month + IOPS/throughput | 50GB pd-balanced boot disks; PVCs 100Gi/10Gi (dev) or 500Gi×4 + 20Gi×3 (prod) | Size from TTL and daily ingest; `premium-rwo` only for data volumes |
| Cloud NAT | Per-IP-hour + data processed | Docker Hub pulls, non-Google egress | Move images to Artifact Registry (PGA) to cut NAT data; NAT logs disabled |
| Internal LoadBalancer | Forwarding-rule hours | One ILB (8123/9000 on one Service) | Use `ClusterIP` for in-cluster-only access |
| GCS | GiB-month by class + operations (A/B) + retrieval | Bronze growth, Iceberg data/metadata, noncurrent versions, list/read frequency | Lifecycle cooling (30/90d), temp delete at 7d, keep 3 noncurrent versions |
| Pub/Sub | Throughput tiers + retention | Event volume, 7-day retention (`604800s`) | Shorten retention only if replay needs allow |
| Dataflow | Worker vCPU-hours + memory + disk + Streaming Engine (if enabled) | Always-on streaming workers (`STREAM_MAX_WORKERS=2`, n1-standard-2, 30GB) | Tune max workers/machine type; avoid overlapping jobs (drain before redeploy) |
| Dataproc Serverless | DCU-hours + storage | Daily 24h lookback scan + weekly maintenance | Control `lookback-hours`, maintenance frequency; idempotent retries still bill |
| Secret Manager | Active versions + access operations (tiny) | 2 secrets, few versions | Disable/destroy old versions |
| Artifact Registry | Storage GiB-month + downloads | Image count and layer size | Clean old tags; keep scanned images only |
| Cloud Logging / Monitoring | Ingestion beyond free tier; alert conditions | Dataflow/Dataproc/GKE logs, GMP series cardinality | Log levels, avoid high-cardinality labels, keep NAT logs off |

### 9.2 Cost Driver Map

```mermaid
flowchart TB
    BILL["Monthly bill"] --> CE["Compute / GKE"]
    BILL --> ST["Storage / GCS"]
    BILL --> AN["Analytics / Streaming"]
    BILL --> NW["Network"]
    BILL --> OB["Observability"]
    CE --> N1["GKE cluster fee (1 zonal cluster)"]
    CE --> N2["general pool (Spot, 1-3 nodes)"]
    CE --> N3["clickhouse pool (non-Spot, 1-3 nodes)"]
    CE --> N4["PVCs: premium-rwo + boot disks"]
    ST --> S1["bronze STANDARD → NEARLINE(30d) → COLDLINE(90d)"]
    ST --> S2["lakehouse/ Iceberg data + up to 3 metadata versions"]
    ST --> S3["versioned noncurrent objects / soft-deleted objects"]
    AN --> A1["Dataflow resident workers + Streaming Engine"]
    AN --> A2["Dataproc Serverless DCU (daily + weekly)"]
    NW --> W1["Cloud NAT data + IP hours"]
    NW --> W2["ILB forwarding rule"]
    OB --> O1["Log ingestion (GKE / Dataflow / Dataproc)"]
    OB --> O2["GMP samples + alerts"]
```

### 9.3 Budgets, Alerts, and Bill Visibility

- Set **monthly budgets** in Billing with thresholds (e.g. 80% and 100%), notifying email or Pub/Sub (which can trigger Cloud Functions to label or stop non-prod resources).
- Export billing to BigQuery and aggregate by label/project/service for showback and trend analysis. The repo labels buckets, topics, subscriptions, secrets, the AR repo, and GKE cluster/nodes with `labels = { app = "lakehouse" }`, but has **no `env`/`team`/`cost-center`** label — a cost-attribution gap. Add `env = var.environment` and `team` to the `labels` default and aggregate by label in BigQuery (note: some resources such as IAM bindings and alert policies do not support labels).
- Budget alerts are notifications, not hard caps. The real controls remain Terraform variables (node maxima, storage, retention).

### 9.4 Right-Sizing and Capacity-Cost Tradeoffs

- **ClickHouse nodes**: with prod requests, `n2-standard-4` holds ~1 server Pod per node (4.5). If sustained CPU utilization is below ~40%, keep 4 nodes but consider lowering CPU/memory requests after measurement, or use the single-replica `values.yaml` outside production.
- **Keeper**: 3 × 0.5 vCPU/1Gi packs onto 1–2 nodes; `ScheduleAnyway` spreading allows sharing.
- **General pool**: `general_min_nodes=1` keeps one idle node even with no workloads (the repo default; `0` is possible but check system components). Don't merge pools — isolation is the point.
- **Dataflow**: `n1-standard-2` is an older family; `n2` often has better price/performance, validate with Beam/runtime and regional availability. Streaming Engine moves shuffle state off workers (fewer workers, separate charge) — measure with real throughput and backlog.
- **GCS**: keep `temp/` at 7 days; consider a retention rule for `deadletter/events/` (e.g. delete or Nearline after 30 days) so dead letters don't grow storage silently.
- **Logs**: tune worker log levels for Dataflow if volume grows; Dataproc Serverless logs are driver-centric and usually modest.

### 9.5 Dev vs Prod Overlay Cost Differences

| Item | dev defaults | prod overlay + tfvars | Direction |
| --- | --- | --- | --- |
| ClickHouse server Pods | 1 (1 shard × 1 replica, 1 vCPU/4Gi) | 4 (2×2, 2 vCPU/8Gi) | up sharply (≈4× compute + 500Gi×4 storage) |
| Keeper Pods | 1 (200m/512Mi, 10Gi) | 3 (500m/1Gi, 20Gi) | up |
| ClickHouse pool | min 1 / max 3, non-Spot | min ≥2–4 / max ≥4–6 (from requests) | up; `max_surge=1` needs one spare slot |
| General pool | Spot=true | `general_spot=false` | up (on-demand vs Spot) |
| ILB source ranges / PDB / PodMonitoring | off / none / off | on | near zero (small GMP sample cost) |
| Deletion protection / control-plane allowlist | none / 0.0.0.0/0 | true / office IPs | zero cost, compliance-required |

**Conclusion**: for non-production, default values + Spot + `make tf-destroy` between sessions is the key cost control. Production cost concentrates in ClickHouse nodes/storage, resident Dataflow workers, and GCS storage.

### 9.6 Teardown Strategy

```bash
make tf-destroy      # interactive; force_destroy=false blocks deleting a non-empty bucket
gcloud storage rm --recursive gs://$BUCKET   # destructive: only when data is truly disposable
```

- Before destroying: set `deletion_protection=false` (prod), stop Dataflow jobs (`gcloud dataflow jobs cancel <ID>`), confirm no Dataproc batches running, and uninstall Helm (`helm uninstall clickhouse -n lakehouse`). **StatefulSet PVCs** (`data-clickhouse-server-*`, `data-clickhouse-keeper-*`, created by `volumeClaimTemplates` and carrying no Helm labels) do not disappear with `helm uninstall`; confirm with `kubectl -n lakehouse get pvc` then run `kubectl -n lakehouse delete pvc --all` to stop persistent-disk billing — a common "still paying after teardown" cause.
- GKE deletes node boot disks with the cluster, but PVC-backed PDs are protected and survive; hence uninstall Helm and delete PVCs before `make tf-destroy`.
- Preserve anything you need: the state bucket's versions and any secret versions.

### 9.7 Chapter 9 Self-Check

1. Why can GKE charges continue after `helm uninstall`? (Answer: StatefulSet PVCs are retained and PDs keep billing until deleted.)
2. Which two costs does moving images from Docker Hub to Artifact Registry reduce? (Answer: NAT data processing/egress and retry costs; plus you gain scanning and optional Binary Authorization.)
3. Why is a zonal cluster cheaper? (Answer: one control-plane fee, one set of node replicas, no cross-zone traffic.)

---

## Chapter 10: Cloud Workflows & Cloud Scheduler Platform Usage

### 10.1 Architecture and IAM Chain

[orchestration.tf](../../../infra/orchestration.tf) defines one workflow (`lakehouse-<env>-spark-batch`, `service_account = lakehouse-orchestrator`, `source_contents = file("workflows/submit_batch.yaml")`, `deletion_protection = false`) and two Scheduler jobs:

- `lakehouse-<env>-daily-batch`: `cron = "15 2 * * *"`, `time_zone = "Etc/UTC"`, argument = `batch_workflow_args` (script `pipelines/bronze_to_iceberg.py`, `--lookback-hours`).
- `lakehouse-<env>-iceberg-maintenance`: `cron = "0 3 * * 0"` (Sundays 03:00 UTC), argument = `maintenance_workflow_args` (script `pipelines/iceberg_maintenance.py`, `--retain-days`, `--retain-last-snapshots`).

The shared `locals` are critical: `catalog_warehouse = "bl://projects/<project>/catalogs/<catalog_id>"` and `batch_properties` (`spark.jars.packages` joining `iceberg_spark_runtime` and `iceberg_gcp_bundle`, REST catalog type/URI/warehouse, `io-impl = GCSFileIO`, `x-goog-user-project` header). A typo in any of these breaks batch runs.

### 10.2 `submit_batch.yaml` Line by Line

```yaml
main:
  params: [args]
  steps:
    - init:
        assign:
          - project_id: ${args.project_id}
          - region: ${args.region}
          - runtime_version: ${args.runtime_version}
          - runtime_service_account: ${args.runtime_service_account}
          - main_python_file_uri: ${args.main_python_file_uri}
          - batch_args: ${default(args.batch_args, [])}
          - properties: ${default(args.properties, {})}
    - submit_batch:
        call: googleapis.dataproc.v1.projects.locations.batches.create
        args:
          parent: ${"projects/" + project_id + "/locations/" + region}
          body:
            pysparkBatch:
              mainPythonFileUri: ${main_python_file_uri}
              args: ${batch_args}
            runtimeConfig:
              version: ${runtime_version}
              properties: ${properties}
            environmentConfig:
              execution:
                serviceAccount: ${runtime_service_account}
        result: operation
    - poll_operation:
        call: googleapis.dataproc.v1.projects.locations.operations.get
        args:
          name: ${operation.name}
        result: op
    - is_done:
        switch:
          - condition: ${default(op.done, false)}
            next: check_error
        next: wait
    - wait:
        call: sys.sleep
        args:
          seconds: 30
        next: poll_operation
    - check_error:
        switch:
          - condition: ${default(op.error, null) != null}
            raise: ${op.error}
        next: succeeded
    - succeeded:
        return: ${"Dataproc batch finished: " + operation.name}
```

- **`params: [args]`**: the top-level parameter is `args`; both `gcloud workflows run ... --data='{...}'` and Scheduler HTTP body `{"argument": "<json string>"}` map into it. Note Scheduler's `argument` is a **JSON string** (`local.batch_workflow_args = jsonencode({...})`), not a nested object — that is the Executions API format.
- **Connectors**: `googleapis.dataproc.v1.projects.locations.batches.create` is a built-in Workflow connector; `parent` and `body` mirror the REST API (camelCase). Workflows authenticates with its service account (`lakehouse-orchestrator`), which needs `roles/dataproc.editor` and actAs on `lakehouse-batch`.
- **Async polling**: `batches.create` returns a long-running Operation (`operation.name`); every 30s `operations.get` checks `default(op.done, false)`; not done → `wait` (`sys.sleep 30`) → `poll_operation`. Standard Workflow pattern for long jobs.
- **Error handling**: once done, `check_error` raises `op.error` when `default(op.error, null) != null` (execution becomes FAILED with the error visible); otherwise returns the success string.
- **Evolution note**: the polling loop has no explicit iteration cap; a Dataproc operation that never finishes would loop until the workflow's execution timeout. Production can add retry/limit logic; alternatively rely on Workflows `retry` blocks around the polling call.

### 10.3 Cloud Scheduler HTTP Target and OAuth

```hcl
resource "google_cloud_scheduler_job" "daily_batch" {
  schedule  = var.batch_schedule          # 15 2 * * *
  time_zone = "Etc/UTC"
  http_target {
    http_method = "POST"
    uri = "https://workflowexecutions.googleapis.com/v1/projects/${var.project_id}/locations/${var.region}/workflows/${google_workflows_workflow.spark_batch.name}/executions"
    headers = { "Content-Type" = "application/json" }
    body = base64encode(jsonencode({ argument = local.batch_workflow_args }))
    oauth_token { service_account_email = google_service_account.scheduler.email }
  }
  retry_config {
    retry_count          = 1
    max_retry_duration   = "300s"
    min_backoff_duration = "30s"
    max_backoff_duration = "120s"
  }
}
```

- **Why an HTTP target**: Scheduler has no native "Workflows" target type, so it POSTs to `workflowexecutions.googleapis.com/v1/.../executions`; `oauth_token` makes `lakehouse-scheduler` the caller, and the API checks `roles/workflows.invoker`.
- **`base64encode`**: Scheduler's `body` must be a base64-encoded string.
- **Retries**: `retry_count=1` retries a failed HTTP request once, within 300s total, backing off 30s–120s. This covers only **creating the workflow execution** (5xx/network), not Dataproc job failure inside the workflow — re-trigger with `make batch-run` (idempotent MERGE).
- **Time zone**: `Etc/UTC` is explicit to avoid project/environment defaults; the cron is UTC too (`15 2 * * *` UTC = 10:15 Beijing time).

### 10.4 Execution Sequence and Retry Boundaries

```mermaid
sequenceDiagram
    autonumber
    participant S as Cloud Scheduler<br/>daily-batch
    participant W as Workflows<br/>spark-batch (orchestrator SA)
    participant D as Dataproc API
    participant B as Dataproc Serverless Batch<br/>(batch SA)
    participant G as GCS / BigLake

    S->>W: POST executions (OAuth=scheduler SA, body=base64(argument))
    alt executions POST fails (5xx/timeout)
        S->>W: retry once (backoff 30–120s, max 300s)
    end
    W->>D: batches.create(pysparkBatch, runtimeConfig, environmentConfig)
    D-->>W: operation (not done)
    loop every 30s until done
        W->>D: operations.get(name)
        D-->>W: op (done=false / true)
    end
    alt op.error != null
        W-->>S: execution FAILED (raise op.error)
    else success
        W-->>S: execution SUCCEEDED, returns "Dataproc batch finished: ..."
    end
    D->>B: schedule execution
    B->>G: read bronze → MERGE INTO silver (or maintenance)
```

### 10.5 Monitoring Executions and Troubleshooting

```bash
gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" --limit=5
gcloud workflows executions describe <EXECUTION_ID> \
  --workflow=lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION"
gcloud workflows run lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" \
  --project="$PROJECT_ID" --data='{"project_id":"...","region":"asia-east1",...}'
gcloud dataproc batches list --region="$REGION" --limit=10
gcloud dataproc batches describe <BATCH_ID> --region="$REGION"
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50
```

| Symptom | Likely cause | Action |
| --- | --- | --- |
| Scheduler returns 403 | `lakehouse-scheduler` lacks `workflows.invoker`, or no actAs on orchestrator SA, or deployer lacked actAs on scheduler SA | Check `gcloud workflows executions list`; compare with iam.tf |
| Workflow fails in `submit_batch` with 403 | orchestrator lacks `dataproc.editor` or `serviceAccountUser` on batch SA | Compare with the 5.2 matrix |
| `submit_batch` 400 (`mainPythonFileUri` unreadable) | orchestrator lacks bucket `objectViewer`, or scripts not published | Run `make publish-batch` and re-trigger |
| Workflow FAILED with a Spark error in `op.error` | Iceberg jar/runtime mismatch, missing BigLake permission, catalog not created | Read Dataproc driver logs; check `dataproc_runtime_version` vs `iceberg_spark_runtime`; run bootstrap |
| Scheduler did not fire | Job paused, cron timezone misunderstanding, non-UTC schedule | `gcloud scheduler jobs describe` / `resume` |
| Duplicate data after retries | Retry/manual rerun | MERGE idempotency and `source.ts >= target.ts` guard; avoid concurrent writers |

### 10.6 Chapter 10 Self-Check

1. Why can one workflow serve both the daily batch and the weekly maintenance? (Answer: all differences come through `args` — script URI and `batch_args`; `batch_properties` are shared.)
2. Can `retry_config` retry a failed Dataproc job? (Answer: no; it only retries the Scheduler HTTP POST that creates the workflow execution.)
3. Why is `argument` a string? (Answer: the Workflows Executions API expects `argument` as JSON text, so `jsonencode` then wrap in `{ argument = ... }` and base64 for the Scheduler body.)

---

## Chapter 11: Expert Topics

### 11.1 Platform Engineering Operating Model

The platform team's product is an **internal developer platform**: Terraform-defined infrastructure, hardened charts, CI gates, runbooks, and alerts are features; data/pipeline teams are internal customers.

| Role | Owns | Repo assets |
| --- | --- | --- |
| Platform engineering | `infra/`, `charts/`, networking, IAM, cluster upgrades, cost, observability base | all `.tf`, `charts/clickhouse`, `ci.yml` |
| Data engineering | `pipelines/`, `sql/`, data contracts, code publishing | `pipelines/streaming`, `pipelines/batch`, `sql/clickhouse` |
| SRE / on-call | Alert response, SLOs, postmortems, capacity reviews | `docs/operations.md` §7 playbooks |
| Security | Supply-chain gates, IAM reviews, compliance (CMEK/VPC-SC/Binary Authorization) | `docs/security.md`, CI, AR |

**Change management**: infra changes via PR + `terraform plan` review; chart changes via PR + `helm template` diff; production apply separated from review; destructive actions (destroy, IAM widening, bucket deletion) need two-person approval and a change window.

### 11.2 GitOps and Policy-as-Code

```mermaid
flowchart LR
    DEV["Developer PR"] --> CI["CI gates<br/>tests / pip-audit / fmt / validate / helm lint / images"]
    CI -->|"merge to main"| GIT["Git repo = desired state"]
    GIT --> CD["GitOps controller<br/>Argo CD / Config Sync (future)"]
    CD -->|"sync Helm chart + values-prod"| CH["GKE cluster: ClickHouse"]
    GIT --> TF["Terraform pipeline<br/>(OIDC/Workload Identity Federation)"]
    TF -->|"plan → human approval → apply"| GCP["GCP infrastructure"]
    GIT --> POL["Policy-as-code<br/>OPA/Gatekeeper, GKE Policy Controller, Org Policy"]
    POL -->|"admission deny / audit"| CH
    POL -->|"compliance checks (Conftest/OPA/Checkov)"| TF
```

- **GitOps**: desired cluster state lives in Git and a controller (Argo CD or GKE Config Sync/Config Connector) reconciles and reports drift. Today the repo deploys with manual `make helm-install`. When migrating: **a Helm release must have exactly one owner** (never local Helm and Argo managing the same release); `clickhouse-credentials` must not enter Git (use Secret Manager CSI or External Secrets Operator).
- **Policy-as-code**: Gatekeeper/OPA enforces admission rules (no `:latest`, required `securityContext`, no hostPath); GKE Policy Controller ships Pod Security Standards bundles; Terraform-side Conftest/OPA, Checkov, or tfsec add static checks in CI; Org Policy provides hard guardrails (no external IPs, no SA keys).
- **Multi-env Git layout**: `envs/dev`, `envs/prod` directories with their own values/tfvars, reusing Kustomize/Helm overlays.

### 11.3 Levels of Multi-Environment Isolation

| Mechanism | Strength | Cost/complexity | When |
| --- | --- | --- | --- |
| Variables (`environment=dev/prod`) | weak: shared project IAM, quotas, APIs | lowest | Teaching, POC, single team |
| One GCP project per environment | medium-strong: IAM, quota, billing, APIs isolated | low (multi-directory Terraform) | **Recommended production starting point** |
| Folders + Org Policies + centralized logs/billing | strong: unified governance with project isolation | medium | Multi-team / multi-BU |
| VPC-SC service perimeter + dedicated network | very strong: data cannot leave the boundary | high: Access Context Manager and dependency analysis | Regulated data |
| Separate orgs / billing accounts | strongest | highest | Strong compliance |

- Recommended path: first **project per environment + separate state prefixes + tfvars** (code stays shared), then folders, Org Policies (no SA keys, no external IPs), and VPC-SC. Share only Artifact Registry (central project with cross-project `artifactregistry.reader`) and the state bucket (separate prefixes, or separate buckets).
- Cross-project side effects to plan: BigLake, Pub/Sub, Dataflow APIs and SAs live per project; Dataflow reading a Secret needs cross-project `secretAccessor` or a replicated secret; bucket IAM already accepts cross-project members (`serviceAccount:...`).

### 11.4 Disaster Recovery (DR): RTO/RPO and Tradeoffs

| Scenario | Impact | Default (zonal + regional bucket + auto Secret) RPO/RTO | Hardened option |
| --- | --- | --- | --- |
| Single Pod/node failure | retries / replica takeover | RPO≈0, RTO seconds–minutes | Prod 2×2 + PDB already covers it |
| Single zone failure (`asia-east1-a`) | GKE unavailable; ClickHouse unqueryable | RPO≈0 (GCS/Pub/Sub live regionally); RTO hours (rebuild cluster) | Regional GKE (3-zone control plane + multi-zone nodes), dual/multi-region GCS, cross-zone state backup, IaC for fast rebuild |
| ClickHouse data corruption | serving layer down | RPO acceptable (replay from bronze); RTO hours (full replay) | PDB + replicas + periodic replay drills |
| GCS object deleted/overwritten | source of truth damaged | Versioning + soft delete: RPO seconds per object; RTO minutes | Bucket lock/retention, cross-bucket/region copies, CMEK key backup |
| Iceberg metadata corruption | table unusable | Snapshots retained 7 days / 5 snapshots | Longer retention, metadata backup, catalog export |
| Region-wide outage | everything down | Regional GCS/Pub/Sub survive; GKE waits for region recovery | Multi-region architecture (out of scope); DR runbook + drills |
| Terraform state corruption | cannot change infra | Restore older generation from versioned state bucket | Separate state project, locking, cross-location backup |

**Definitions**: RPO = acceptable data loss window (ClickHouse rebuildable from bronze → high tolerance; bronze → near-zero via versioning). RTO = acceptable downtime (minute-level real-time queries require replicas + regional cluster; hour-level tolerance allows zonal rebuild). Match investment to business RTO/RPO and **drill regularly**: a backup that has never been restored is a hypothesis.

### 11.5 Cluster Upgrade Strategy

```mermaid
flowchart LR
    A["Watch release channel<br/>REGULAR announcements"] --> B["Observe upgrade in dev<br/>inside the 18:00 UTC window"]
    B --> C{"dev validation passed?<br/>Pod Ready / writes / probes / metrics"}
    C -->|"yes"| D["Prod: confirm window and exclusions<br/>(add maintenance_exclusion for freeze days)"]
    C -->|"no"| E["Evaluate: pause node auto-upgrade or<br/>hold channel (control plane cannot roll back)"]
    D --> F["Node pools SURGE max_surge=1 max_unavailable=0<br/>cordon→drain→delete one at a time"]
    F --> G["PDB minAvailable=2 constrains evictions<br/>ClickHouse rolls in reverse ordinal order"]
    G --> H["Verify system.replicas.is_readonly=0<br/>replica delay and end-to-end ILB queries"]
    H --> I["Log the upgrade event; helm rollback if needed (app layer only)"]
```

- **Control-plane upgrades** follow the release channel (`REGULAR`) and cannot be rolled back; nodes can pause auto-upgrade (`management.auto_upgrade=false`) temporarily, but remember to resume and schedule a window.
- **Decouple app and node upgrades**: `helm upgrade` changes images/config; the suite change in `gke.tf` changes Kubernetes/node images. Both should go through maintenance windows, never stacked.
- **Blue/green (major versions)**: new node pool (new machine type/image/taint) → migrate workloads → validate → delete old pool. For major ClickHouse upgrades, validate the same chart/values in dev, then `helm upgrade` in prod and watch replication.
- **Pre-upgrade checks**: backup/snapshots, `kubectl get pdb`, node quota (surge needs +1 node), PDB headroom, and `max_nodes - current_nodes ≥ 1`.

### 11.6 Incident Response and On-Call

1. **Severity**: Sev1 (real-time serving fully down / data-loss risk) → immediate response, status page, incident commander; Sev2 (lag SLO breach, failed batch that can rerun) → handle on shift; Sev3 (single task failure, disk trend warning) → business hours.
2. **First 5 minutes**: confirm blast radius (`kubectl -n lakehouse get pods`, `gcloud dataflow jobs list --status=active`, is GCS growing?) → stop bleeding (pause upstream, read-only, scale workers) → notify.
3. **Diagnostics**: alert `documentation` hints → runbook section → Cloud Logging queries → ClickHouse `system.*` tables → GMP dashboards.
4. **Recovery list** (e.g. DLQ alert): inspect `deadletter/events/` → sample to locate field/format issues → fix upstream or parser → republish DLQ messages for replay → confirm DLQ is zero. **Never ack unknown DLQ messages** (docs/operations.md §7.1).
5. **Postmortem**: blameless; timeline, root cause, detection time, mitigation time, action items with owners; turn follow-ups into automation (alert thresholds, probes, runbooks, CI checks).
6. **On-call handover**: are alerts actionable, runbooks current, silences and escalation paths configured?

### 11.7 Platform SLOs and Governance

- Four measurable platform commitments: **delivery** (CI duration, change failure rate, rollback time), **infrastructure availability** (control plane/ILB/alerting pipeline), **security compliance** (high-severity image block rate, digest coverage, SA key count = 0), **cost efficiency** (cost per million events, idle-resource ratio). Data-service SLOs (Chapter 7) sit on top.
- **Governance**: quarterly platform review (SLO attainment, postmortems, cost review, security baseline); change calendar (freeze windows); exception approvals (e.g. temporarily disabling deletion protection); docs reviewed with code (`docs/` in the same PR as `charts/`).
- **Don't hard-code SLOs**: start lenient to avoid noise, tighten as maturity grows; every SLO needs an owner, measurement method, alert link, and error-budget policy.

### 11.8 Showback / Chargeback

- **Showback**: show each team/environment its consumption without billing. Label resources with `env`, `team`, `cost-center` (the repo only has `app=lakehouse` — complete it), export Billing to BigQuery, aggregate by label, visualize in Looker Studio.
- **Chargeback**: internal settlement using agreed allocation rules (fixed platform share per environment, Dataflow by event volume, GCS by GiB, spike handling, dispute process).
- Front-load cost control in Terraform defaults (`general_max_nodes=3`, `clickhouse_max_nodes=3`, alert thresholds) and require a "cost impact" note in infrastructure PRs.

### 11.9 Terraform at Scale

| Challenge | Approach |
| --- | --- |
| State bloat / blast radius | Split root modules by blast radius (network, GKE, storage, IAM, observability), wire via remote-state outputs |
| Multi-env | `envs/<env>` directories + shared `modules/`, or Terragrunt; **avoid workspaces** for envs (same config/backend, weak env modeling, easy to target the wrong env) |
| Team workflow / approvals | PR-based `terraform plan` comments (Atlantis/GitHub Actions); store plan artifacts; apply only reviewed plans |
| Provider upgrades | Lock file + dev first + CI validate; avoid major version jumps |
| Drift | Scheduled `terraform plan` alerts; `lifecycle { ignore_changes }` only with a commented reason |
| Credentials | Workload Identity Federation (OIDC) in CI, no SA JSON keys; sensitive `TF_VAR_` from secrets |
| Importing existing resources | `terraform import`, or `import`/`moved` blocks (Terraform 1.5+); reconcile with a clean plan |
| Module distribution | Internal registry / GCS module source; SemVer module versions |
| Performance | Minimize `depends_on`, prefer `for_each` parallelism, split huge resources; note `google_project_service` wait-all serialization |

- **Practical path for this repo**: copy `infra/` into `envs/dev`/`envs/prod`, extract `modules/{network,gke,storage,iam,orchestration,monitoring}` exposing IDs/names as outputs, and keep roots for orchestration and state only.

### 11.10 Chapter 11 Self-Check

1. Main risk of separating dev/prod only by variables in one project? (Answer: project-level IAM, quotas, APIs and some billing views are shared; dev credentials can affect prod resources — at minimum split projects.)
2. Why is ClickHouse's RPO tolerance higher than GCS's? (Answer: ClickHouse is derived and rebuildable from bronze; GCS is the source of truth.)
3. Biggest Helm pitfall when moving to GitOps? (Answer: multiple controllers/local Helm managing the same release causes ownership conflicts and drift; enforce a single owner.)

---

## Chapter 12: Lab Manual

> Run all labs in Bash from the repository root with the Chapter 1 variables exported and `gcloud auth login` + `gcloud auth application-default login` done (Windows: Git Bash / WSL / Cloud Shell). Each lab lists **Goal → Commands → Expected observations → Reflection question**.

### Lab 1: Terraform Init, Plan, Apply, and Outputs

**Goal**: walk `make tf-init / tf-plan / tf-apply` and read the plan and outputs.

```bash
make tf-init
terraform -chdir=infra validate
make tf-plan
make tf-apply
terraform -chdir=infra output
```

**Expected**: `validate` prints `Success! The configuration is valid.`; the first plan ends with `Plan: ... to add, 0 to change, 0 to destroy.` (~60 resources: 15 `google_project_service`, 4 network, 3 GKE, 4 Pub/Sub, 4 storage/registry/secrets, 6 SAs, 20 IAM bindings, 3 orchestration, 2 alerts); the first apply takes ~8–12 minutes (the GKE cluster dominates); `output` shows 17 outputs including `bucket_name`, `cluster_name`, `get_credentials_command`, `stream_subscription`, `workflow_name`, `artifact_registry_repository`. A second `make tf-plan` reports `No changes.`

**Reflection**: why is the second plan empty? (Answer: state records everything and nothing drifted.) If someone adds an IAM binding manually in the console, will the plan catch it? (Answer: no — `google_project_iam_member` only manages what it declares; use `gcloud projects get-iam-policy` or audits to find extras.)

### Lab 2: Cluster Credentials and Network Posture

```bash
make kubeconfig
kubectl config current-context
kubectl get nodes -o wide
kubectl get nodes -l workload=clickhouse -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.taints}{"\n"}{end}'
gcloud compute instances list --filter="labels.app=lakehouse" --format="table(name,zone.basename(),machineType.basename(),status)"
gcloud container clusters describe lakehouse --zone "$ZONE" --project "$PROJECT_ID" \
  --format="yaml(privateClusterConfig,masterAuthorizedNetworksConfig,releaseChannel,maintenancePolicy)"
```

**Expected**: `EXTERNAL-IP` is `<none>` for every node; general-pool nodes lack `workload=clickhouse`; clickhouse-pool nodes carry the label and taint `workload=clickhouse:NoSchedule`; the instance list shows `e2-standard-2` and `n2-standard-4` machines (for general nodes, `gcloud compute instances describe <name> --zone "$ZONE" --format="value(scheduling.provisioningModel)"` → `SPOT`; clickhouse nodes → `STANDARD`); `describe` shows `enablePrivateNodes: true`, `enablePrivateEndpoint: false`, `masterIpv4CidrBlock: 172.16.0.0/28`, `releaseChannel.channel: regular`, `cidrBlocks: 0.0.0.0/0` (dev; tighten in prod).

**Reflection**: the general pool has no business Pods in dev, yet a node exists — why? (Answer: `general_min_nodes=1`; autoscaling never scales to zero by default.)

### Lab 3: Bootstrap, Secret Sync, and Dev Helm Install

```bash
make bootstrap
make secrets
kubectl -n lakehouse get secret clickhouse-credentials -o jsonpath='{.data}' | head -c 200; echo
make helm-install
kubectl -n lakehouse get pods,pvc,svc,networkpolicy -o wide
kubectl -n lakehouse get svc clickhouse -o jsonpath='{.status.loadBalancer.ingress[0].ip}'; echo
make ddl
```

**Expected**: `bootstrap` prints its four steps (catalog created or already exists; two secret versions generated; two `.py` files published); `secrets` creates `clickhouse-credentials` whose `data` holds base64 `password` and `reader_password`; `helm-install` finishes and `helm status clickhouse -n lakehouse` reports `deployed`; `kubectl get pods` shows `clickhouse-keeper-0` and `clickhouse-server-0` both `1/1 Running`, with `NODE` in `gke-lakehouse-clickhouse-...` (nodeSelector/toleration working); `kubectl get pvc` shows `data-clickhouse-keeper-0` and `data-clickhouse-server-0` `Bound`; `svc/clickhouse` gets a `10.x.x.x` internal IP, never a public one; `kubectl get networkpolicy` lists `clickhouse-server` and `clickhouse-keeper`; `kubectl -n lakehouse get pdb` and `get podmonitoring` show nothing yet (dev); after `make ddl`:

```bash
kubectl -n lakehouse exec clickhouse-server-0 -- clickhouse-client --user lakehouse \
  --password "$(gcloud secrets versions access latest --secret lakehouse-dev-clickhouse-password --project $PROJECT_ID)" \
  --query "SHOW TABLES FROM lakehouse"
```

lists `events` and `events_local`.

**Reflection**: why did Keeper also land on the clickhouse pool in dev? (Answer: the chart's `nodeSelector`/`tolerations` are top-level globals applied to both keeper and server templates.)

### Lab 4: Image Supply-Chain Gates

```bash
python scripts/check-images.py charts/clickhouse/values.yaml; echo "exit=$?"
REQUIRE_DIGEST=1 python scripts/check-images.py charts/clickhouse/values.yaml; echo "exit=$?"
make pin-images
git diff -- charts/clickhouse/values.yaml | head -20
REQUIRE_DIGEST=1 python scripts/check-images.py charts/clickhouse/values.yaml; echo "exit=$?"
cp charts/clickhouse/values.yaml /tmp/values-latest.yaml
sed -i 's/tag: "26.3"/tag: "latest"/' /tmp/values-latest.yaml
python scripts/check-images.py /tmp/values-latest.yaml; echo "exit=$?"
git checkout -- charts/clickhouse/values.yaml   # restore after the lab so committed digests are not overwritten
```

**Expected**: default mode prints `WARN clickhouse/clickhouse-server:26.3 has no digest pinned (run: make pin-images)` (and the keeper line), then `image checks passed`, `exit=0`; `REQUIRE_DIGEST=1` prints `ERROR ...` and `exit=1`; `make pin-images` needs internet and prints `pinned clickhouse/clickhouse-server:26.3 -> sha256:...`, `pinned clickhouse/clickhouse-keeper:26.3 -> sha256:...`, `2 digest(s) updated in charts/clickhouse/values.yaml`; strict mode then prints `image checks passed` with `exit=0`; `/tmp/values-latest.yaml` prints `ERROR clickhouse/clickhouse-server: tag must be an explicit version, got 'latest'` with `exit=1`. (Offline: skip the pin steps and verify the `:latest` rejection and the strict exit code only.)

**Reflection**: how does `pin-images.py` ensure the written digest is the scanned artifact? (Answer: digest is the sha256 of the manifest; content-addressed and verified on push/pull.)

### Lab 5: Helm Prod Overlay Rendering, Upgrade, and Rollback

```bash
helm template clickhouse charts/clickhouse -f charts/clickhouse/values-prod.yaml > /tmp/prod.yaml
grep -E "^(kind:|  name:)" /tmp/prod.yaml
grep -n "replicas:" /tmp/prod.yaml
grep -n -A3 "kind: PodDisruptionBudget" /tmp/prod.yaml
grep -n -B2 -A2 "load-balancer-type" /tmp/prod.yaml
helm history clickhouse -n lakehouse
helm upgrade clickhouse charts/clickhouse -n lakehouse --wait --timeout 10m \
  --set podAnnotations.exercise=rollback-demo \
  --set serviceAccount.gcpServiceAccount=lakehouse-clickhouse@${PROJECT_ID}.iam.gserviceaccount.com
helm history clickhouse -n lakehouse
helm rollback clickhouse -n lakehouse --wait
helm status clickhouse -n lakehouse
```

**Expected**: prod renders 13 objects (dev renders 11): adds `PodDisruptionBudget` (`minAvailable: 2`) and `PodMonitoring` (port 9363, `/metrics`, 30s, 10s timeout); `replicas:` shows `4` (server) and `3` (keeper); the ILB annotation `networking.gke.io/load-balancer-type: Internal` exists; `loadBalancerSourceRanges` renders `10.0.0.0/8`; after upgrade `helm history` shows revision 2 (`Upgrade complete`) and after rollback revision 3 (`Rollback to 1`), with Pod annotations restored. If you scaled `clickhouse_min_nodes` and the cluster has capacity, run `make helm-install VALUES_FILE=charts/clickhouse/values-prod.yaml` and expect 4 server Pods + 3 Keepers.

**Reflection**: why doesn't rollback delete PVCs? (Answer: PVCs come from StatefulSet `volumeClaimTemplates` and are outside Helm's lifecycle; only template objects roll back.)

### Lab 6: Security Posture Checks

```bash
kubectl -n lakehouse get pod clickhouse-server-0 -o jsonpath='{.spec.securityContext}{"\n"}{.spec.containers[0].securityContext}{"\n"}'
kubectl -n lakehouse get pod clickhouse-keeper-0 -o jsonpath='automountToken={.spec.automountServiceAccountToken}{"\n"}'
kubectl -n lakehouse get networkpolicy clickhouse-server -o yaml | sed -n '1,60p'
kubectl -n lakehouse get podmonitoring   # clickhouse-server after prod overlay
kubectl -n lakehouse get pdb             # clickhouse-server after prod overlay
kubectl -n lakehouse exec clickhouse-server-0 -- bash -c \
  'clickhouse-client --host 127.0.0.1 --user default --query "SELECT 1"'
```

**Expected**: Pod securityContext has `runAsNonRoot: true`, `runAsUser: 101`, `runAsGroup: 101`, `fsGroup: 101`, `seccompProfile.type: RuntimeDefault`; container securityContext has `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`; keeper `automountToken=false`; NetworkPolicy shows two ingress rules on server (same-release podSelector + ipBlock `10.0.0.0/8`) and podSelector-only on keeper. **Extra insight**: because `10.0.0.0/8` includes the Pod range `10.20.0.0/16`, Pods in other namespaces also match the server's ipBlock rule (see 3.4); ports 8123/9000 still require credentials and Keeper ports stay closed to non-release Pods.

### Lab 7: End-to-End Workload Identity Verification

```bash
kubectl -n lakehouse get sa clickhouse -o jsonpath='{.metadata.annotations.iam\.gke\.io/gcp-service-account}{"\n"}'
kubectl -n lakehouse exec clickhouse-server-0 -- bash -c \
  'curl -s -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email; echo'
kubectl -n lakehouse exec clickhouse-server-0 -- bash -c \
  'TOKEN=$(curl -s -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token | sed -E "s/.*\"access_token\":\"([^\"]+)\".*/\1/"); curl -s -H "Authorization: Bearer $TOKEN" "https://storage.googleapis.com/storage/v1/b/${BUCKET}/o?maxResults=1" | head -c 300; echo'
gcloud iam service-accounts get-iam-policy "lakehouse-clickhouse@${PROJECT_ID}.iam.gserviceaccount.com" --format=json
```

**Expected**: the first command prints `lakehouse-clickhouse@<PROJECT_ID>.iam.gserviceaccount.com` (empty means `--set serviceAccount.gcpServiceAccount` was not passed or the KSA name is wrong); the second prints the same GSA email from the metadata server; the third returns the first 300 characters of a GCS object list JSON (proving `storage.objectViewer`; a 403 means the bucket binding is missing). If the image has no `curl`, use:

```bash
kubectl -n lakehouse run wi-check --rm -it --restart=Never --image=curlimages/curl \
  --overrides='{"spec":{"serviceAccountName":"clickhouse"}}' -- \
  curl -s -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email
```

(this Pod pulls from Docker Hub, so Cloud NAT must work.)

**Reflection**: if you rename the KSA to `clickhouse-prod` without touching Terraform, what happens? (Answer: the binding still targets `lakehouse/clickhouse`; the new KSA cannot obtain the GSA token → 403. Update `iam.tf` or keep the name.)

### Lab 8: Observability — Logs, Alerts, Metrics, and Orchestration

```bash
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse" AND resource.labels.container_name="clickhouse"' \
  --project="$PROJECT_ID" --limit=5 --format="table(timestamp,severity,textPayload)"
kubectl -n lakehouse exec clickhouse-server-0 -- bash -c \
  'curl -s localhost:9363/metrics | grep -E "^# TYPE ClickHouse(Metrics_Query|ProfileEvents_FailedInsertQuery|AsyncMetrics_ReplicasMaxAbsoluteDelay)"'
gcloud alpha monitoring policies list --project="$PROJECT_ID" --format="table(displayName,enabled)"
make smoke
make batch-run
sleep 60
gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" --limit=3
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --project="$PROJECT_ID" --limit=5
```

**Expected**: Logging returns ClickHouse container entries (`timestamp`, `severity`, payload); `curl` prints three `# TYPE ... gauge/counter` lines proving port 9363 is reachable inside the Pod (dev has no PodMonitoring, so samples are not yet in Cloud Monitoring); `gcloud alpha monitoring policies list` shows the two `lakehouse-dev: ...` policies with `enabled=True`; `make smoke` publishes a test event (with no Dataflow job deployed it sits in the subscription, and the backlog alert may fire after 5 minutes — a good chance to observe the silent behavior when no channels are configured); `make batch-run` starts a workflow execution (requires `bootstrap` to have published scripts; wait for Dataproc to finish and watch the state move from `RUNNING` to `SUCCEEDED`). In the console's Metrics Explorer, search `ClickHouse` to see GMP-scraped metrics under resource type `prometheus_target` (prod).

### Lab 9: Cost Inventory and Teardown

```bash
gcloud compute instances list --filter="labels.app=lakehouse" --format="table(name,zone.basename(),machineType.basename(),status)"
gcloud storage du -s gs://$BUCKET
gcloud storage ls gs://$BUCKET
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud secrets versions list lakehouse-${ENVIRONMENT}-clickhouse-password --project="$PROJECT_ID"
gcloud billing accounts list
# Teardown drill (only after confirming no data must be kept)
helm uninstall clickhouse -n lakehouse
kubectl -n lakehouse get pvc
kubectl -n lakehouse delete pvc --all
make tf-destroy   # prod tfvars: set deletion_protection=false and apply first; non-empty buckets block destroy
```

**Expected**: only GKE nodes labeled `app=lakehouse` are listed (e2-standard-2 general, n2-standard-4 clickhouse); `gcloud storage du -s` reports total bytes (near zero on a fresh environment); `gcloud storage ls` shows `pipelines/`, `lakehouse/`, `temp/` (if smoke/stream ran); after `helm uninstall`, `get pvc` still shows `data-clickhouse-*` (Bound) until `delete pvc --all`; `make tf-destroy` errors on a non-empty bucket (the `force_destroy=false` guard) — empty it manually if data is disposable, or keep the bucket and destroy only compute. Finally check Billing → Budgets to confirm no lingering spend.

---

## Chapter 13: Self-Check Questions and Answers

**A. Architecture and networking (Chapters 1, 3)**

1. **Q**: Why must ClickHouse use a GKE Internal LoadBalancer? **A**: Dataflow workers are outside the cluster but in the same VPC and need a VPC-routable address; an ILB provides a private VIP without public exposure.
2. **Q**: What does `auto_create_subnetworks = false` mean? **A**: Subnets and secondary ranges are explicitly managed in code, preventing conflicts and drift.
3. **Q**: How do private nodes pull Artifact Registry images? **A**: `private_ip_google_access = true` provides Google API routes; node SA `lakehouse-nodes` holds `artifactregistry.reader`.
4. **Q**: Pod and Service ranges? **A**: `10.20.0.0/16` (pods), `10.21.0.0/20` (services); private control plane `172.16.0.0/28`.
5. **Q**: What is `datapath_provider = "ADVANCED_DATAPATH"`? **A**: GKE Dataplane V2 (eBPF/Cilium), enforcing NetworkPolicy natively and replacing kube-proxy paths.
6. **Q**: Why must production change `master_authorized_cidrs`? **A**: The default `0.0.0.0/0` lets any internet source reach the control-plane endpoint API; narrow it to office/VPN egress IPs.

**B. Terraform (Chapter 2)**

7. **Q**: `for_each` vs `count`? **A**: Keys are stable; adding/removing elements doesn't shift addresses or rebuild resources.
8. **Q**: Purpose of `depends_on = [google_project_service.apis]`? **A**: Ensures APIs are enabled before resources are created, avoiding "API not enabled" on first apply.
9. **Q**: How does GCS state locking work? **A**: A `.tflock` object in the bucket; a concurrent apply fails with a lock error.
10. **Q**: Why doesn't Terraform generate passwords? **A**: They would land in state; `bootstrap.sh` writes Secret Manager versions instead, and state only stores the container and ID.
11. **Q**: Why is `enable_binary_authorization` false by default? **A**: Attestors/policies/attestations must exist first; enforcing without them rejects all Pods.

**C. Kubernetes and Helm (Chapter 4)**

12. **Q**: What does `podManagementPolicy: Parallel` affect? **A**: Only Pod creation/deletion ordering (parallel), not RollingUpdate's reverse-ordinal one-by-one updates; it helps Keeper reach quorum quickly.
13. **Q**: Purpose of the `checksum/config` annotation? **A**: ConfigMap hash changes alter the Pod template, triggering a rolling restart.
14. **Q**: Writable volumes needed under `readOnlyRootFilesystem: true`? **A**: `data` (PVC), `logs`, `run`, `tmp` (emptyDir); config is mounted read-only via `subPath`.
15. **Q**: Difference between `reader` and `lakehouse` accounts? **A**: `lakehouse` uses the `default` profile (read/write/DDL); `reader` uses `readonly=1`; passwords come from two keys of the same Kubernetes Secret.
16. **Q**: With 4 server Pods, what does prod `minAvailable: 2` allow? **A**: Up to 2 simultaneous voluntary disruptions while keeping one replica per shard; node drains happen one node at a time with topology spreading.
17. **Q**: Why 180s server / 60s keeper grace periods? **A**: Time for ClickHouse to finish background work and close Keeper sessions; too short causes SIGKILL and replica repair.

**D. IAM / WI / Secrets (Chapter 5)**

18. **Q**: Three prerequisites for Workload Identity? **A**: Cluster `workload_identity_config.workload_pool`; node pool `workload_metadata_config.mode = GKE_METADATA`; `roles/iam.workloadIdentityUser` binding on the GSA for `<project>.svc.id.goog[ns/ksa]` plus the KSA annotation.
19. **Q**: Why can't `lakehouse-streaming` read the reader password? **A**: The secret-level binding grants `secretmanager.secretAccessor` only on the writer secret.
20. **Q**: Which two permissions does the orchestrator need to run a Dataproc batch? **A**: `roles/dataproc.editor` (submit) and `iam.serviceAccountUser` on `lakehouse-batch` (run as batch SA).
21. **Q**: Why restart the StatefulSet and Dataflow after password rotation? **A**: ClickHouse reads the password from env at startup; Dataflow workers read Secret Manager at startup.

**E. GCS / Observability / Supply Chain / Cost / Orchestration (Chapters 6–10)**

22. **Q**: Behavior of `force_destroy = false` at destroy? **A**: Deleting a non-empty bucket fails and aborts, protecting data; empty it manually first.
23. **Q**: Name the four lifecycle rules. **A**: bronze → Nearline at 30d; bronze → Coldline at 90d; delete temp at 7d; delete noncurrent versions beyond 3.
24. **Q**: PodMonitoring exists but no metrics appear in Cloud Monitoring — common causes? **A**: `managed_prometheus`/Managed Collection disabled; selector mismatch; container not exposing 9363; scrape timeout (10s) or NetworkPolicy blocking.
25. **Q**: Difference between `REQUIRE_DIGEST=1` and default mode? **A**: Default only warns on empty digest; strict mode errors (exit 1); both reject empty tags and `latest`.
26. **Q**: What does Scheduler `retry_config` retry? **A**: Only the HTTP POST to the Workflows Executions API (once, 30–120s backoff, 300s cap); not Dataproc job failures.
27. **Q**: Why `base64encode` the Scheduler body? **A**: Cloud Scheduler's HTTP body field requires a base64-encoded string.
28. **Q**: Direct ways to cut NAT cost? **A**: Mirror images into Artifact Registry (PGA path); remove unnecessary egress; keep NAT logging off (`enable = false`).

**F. Expert (Chapter 11)**

29. **Q**: Why is variable-based environment separation not isolation? **A**: Same project shares project-level IAM, quotas, APIs, and partly billing views; use project per environment.
30. **Q**: Why can ClickHouse's RTO/RPO be looser than GCS's? **A**: ClickHouse is derived and replayable from bronze; GCS is the source of truth relying on versioning/soft delete.

---

## Chapter 14: Cheat Sheet

**Makefile (repo commands)**: `make tf-init` · `make tf-plan` · `make tf-apply` · `make tf-destroy` · `make bootstrap` · `make kubeconfig` · `make secrets` · `make pin-images` · `make helm-install [VALUES_FILE=charts/clickhouse/values-prod.yaml]` · `make ddl` · `make publish-batch` · `make stream-deploy` / `make stream-update` · `make batch-run` / `make maintenance-run` · `make smoke` · `make test` · `make lint` · `make cve`

**gcloud**

```bash
# GKE
gcloud container clusters get-credentials lakehouse --zone $ZONE --project $PROJECT_ID
gcloud container clusters describe lakehouse --zone $ZONE --project $PROJECT_ID
gcloud container node-pools list --cluster lakehouse --zone $ZONE
# IAM
gcloud projects get-iam-policy $PROJECT_ID --format=json | jq '.bindings[] | select(.members[]? | contains("lakehouse-"))'
gcloud iam service-accounts get-iam-policy lakehouse-clickhouse@$PROJECT_ID.iam.gserviceaccount.com
gcloud iam service-accounts keys list --iam-account=lakehouse-nodes@$PROJECT_ID.iam.gserviceaccount.com --managed-by=user
# Secret Manager
gcloud secrets versions add lakehouse-dev-clickhouse-password --data-file=-
gcloud secrets versions access latest --secret lakehouse-dev-clickhouse-password --project $PROJECT_ID
gcloud secrets versions disable <VERSION> --secret lakehouse-dev-clickhouse-password
# GCS
gcloud storage ls --versions gs://$BUCKET/bronze/events/ | head
gcloud storage cp "gs://$BUCKET/<obj>#<generation>" gs://$BUCKET/<obj>
gcloud storage du -s gs://$BUCKET
# Pub/Sub / Dataflow / Dataproc / Workflows
gcloud pubsub topics publish lakehouse-dev-events-raw --message='{"event_id":"1","event_type":"test","ts":1734652800123}'
gcloud pubsub subscriptions pull lakehouse-dev-events-dlq-sub --limit=20 --auto-ack
gcloud dataflow jobs list --region=$REGION --status=active
gcloud dataflow jobs drain <JOB_ID> --region=$REGION
gcloud dataproc batches list --region=$REGION --limit=10
gcloud workflows run lakehouse-dev-spark-batch --location=$REGION --data='{...}'
gcloud workflows executions list lakehouse-dev-spark-batch --location=$REGION --limit=5
# Logs / alerts / images
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse"' --limit=50
gcloud alpha monitoring policies list --project=$PROJECT_ID
gcloud artifacts docker images scan ${REPO}/clickhouse-server:26.3 --location=$REGION --format=json
gcloud artifacts docker images list ${REPO} --include-tags
```

**kubectl**

```bash
kubectl -n lakehouse get pods,pvc,svc,networkpolicy,pdb,podmonitoring -o wide
kubectl -n lakehouse logs clickhouse-server-0 -c clickhouse --tail=200
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client --user lakehouse --password "$PW" --query "SELECT 1"
kubectl -n lakehouse describe pod clickhouse-server-0
kubectl -n lakehouse rollout status statefulset/clickhouse-server
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse get events --sort-by=.lastTimestamp | tail -20
kubectl -n lakehouse top pods
```

**terraform**

```bash
terraform -chdir=infra init | init -migrate-state | init -upgrade
terraform -chdir=infra fmt -recursive
terraform -chdir=infra validate
terraform -chdir=infra plan -var="project_id=..." -out=tfplan
terraform -chdir=infra apply tfplan
terraform -chdir=infra output [-json]
terraform -chdir=infra state list
terraform -chdir=infra import <addr> <id>
```

**helm**

```bash
helm lint charts/clickhouse [-f charts/clickhouse/values-prod.yaml]
helm template clickhouse charts/clickhouse [-f charts/clickhouse/values-prod.yaml]
helm upgrade --install clickhouse charts/clickhouse -n lakehouse --wait --timeout 15m -f charts/clickhouse/values-prod.yaml
helm history clickhouse -n lakehouse
helm rollback clickhouse [REVISION] -n lakehouse --wait
helm get manifest clickhouse -n lakehouse
helm get values clickhouse -n lakehouse
helm status clickhouse -n lakehouse
helm uninstall clickhouse -n lakehouse
```

---

## Chapter 15: Glossary

| Term | Definition |
| --- | --- |
| Alias IP / VPC-native | Pods and Services draw IPs from subnet secondary ranges, natively routable in the VPC |
| Secondary IP range | Additional CIDR on a subnet reserved for Pods or Services |
| Private Google Access (PGA) | Internal routing allowing instances without public IPs to reach Google APIs |
| Cloud NAT | Managed SNAT for egress from instances without public IPs |
| Master Authorized Networks | Allowlist of source CIDRs permitted to reach the GKE control-plane API endpoint |
| GKE Dataplane V2 | Cilium/eBPF network dataplane with native NetworkPolicy enforcement |
| Release channel | GKE control-plane/node auto-upgrade cadence (RAPID/REGULAR/STABLE) |
| Maintenance window | Time window during which automatic upgrades/repairs may run |
| Shielded VM | Hardened VM with Secure Boot, vTPM, Integrity Monitoring |
| Taint / Toleration | Node scheduling exclusion mechanism |
| Spot VM | Discounted preemptible instance type |
| PodDisruptionBudget (PDB) | Limits concurrent voluntary Pod disruptions |
| topologySpreadConstraints | Controls Pod skew across nodes/zones |
| Headless Service | Service with `clusterIP: None` publishing per-Pod DNS records |
| Internal LoadBalancer (ILB) | VPC-internal load balancer |
| Workload Identity (WI) | Keyless KSA ↔ GSA mapping mechanism |
| GSA / KSA | Google service account / Kubernetes ServiceAccount |
| actAs / `iam.serviceAccountUser` | Permission to run a resource as another service account |
| Uniform Bucket-Level Access (UBLA) | IAM-only GCS access model with ACLs disabled |
| Public Access Prevention (PAP) | Hard switch disabling public access to a bucket |
| Dead-Letter Queue (DLQ) | Isolation for messages that failed repeatedly |
| GMP / PodMonitoring | Google Cloud Managed Service for Prometheus and its scrape CRD |
| Artifact Analysis | Vulnerability and metadata scanning for Artifact Registry |
| Binary Authorization | Attestation-based admission control for images |
| SLI / SLO / Error Budget | Measured signal / target threshold / 1 − SLO failure allowance |
| RPO / RTO | Tolerable data-loss window / service downtime |
| CMEK | Customer-managed encryption keys via Cloud KMS |
| VPC Service Controls | Logical perimeter preventing data exfiltration |
| SBOM | Software bill of materials |
| DCU | Dataproc Serverless resource billing unit (DCU-hour) |

---

## Chapter 16: Official Links

| Topic | Link |
| --- | --- |
| GKE documentation | https://cloud.google.com/kubernetes-engine/docs |
| GKE Workload Identity | https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity |
| GKE network overview | https://cloud.google.com/kubernetes-engine/docs/concepts/network-overview |
| GKE cluster hardening | https://cloud.google.com/kubernetes-engine/docs/how-to/hardening-your-cluster |
| Workload Identity Federation / IAM | https://cloud.google.com/iam/docs/workload-identity-federation |
| IAM overview | https://cloud.google.com/iam/docs/overview |
| Secret Manager | https://cloud.google.com/secret-manager/docs |
| Cloud Storage | https://cloud.google.com/storage/docs |
| Cloud Storage lifecycle management | https://cloud.google.com/storage/docs/lifecycle |
| Artifact Registry | https://cloud.google.com/artifact-registry/docs |
| Artifact Analysis | https://cloud.google.com/artifact-analysis/docs |
| Binary Authorization | https://cloud.google.com/binary-authorization/docs |
| Cloud Monitoring | https://cloud.google.com/monitoring/docs |
| Managed Service for Prometheus | https://cloud.google.com/stackdriver/docs/managed-prometheus |
| Cloud Logging | https://cloud.google.com/logging/docs |
| Cloud Workflows | https://cloud.google.com/workflows/docs |
| Cloud Scheduler | https://cloud.google.com/scheduler/docs |
| VPC documentation | https://cloud.google.com/vpc/docs |
| Cloud NAT | https://cloud.google.com/nat/docs |
| Pub/Sub | https://cloud.google.com/pubsub/docs |
| Dataflow | https://cloud.google.com/dataflow/docs |
| Dataproc Serverless | https://cloud.google.com/dataproc-serverless/docs |
| BigLake | https://cloud.google.com/biglake/docs |
| Cloud KMS | https://cloud.google.com/kms/docs |
| VPC Service Controls | https://cloud.google.com/vpc-service-controls/docs |
| Architecture Framework: cost optimization | https://cloud.google.com/architecture/framework/cost-optimization |
| Terraform Google provider | https://registry.terraform.io/providers/hashicorp/google/latest/docs |
| Terraform GCS backend | https://developer.hashicorp.com/terraform/language/backend/gcs |
| Helm documentation | https://helm.sh/docs |
| Kubernetes documentation | https://kubernetes.io/docs |
| Kubernetes NetworkPolicy | https://kubernetes.io/docs/concepts/services-networking/network-policies |
| Kubernetes Pod Security Standards | https://kubernetes.io/docs/concepts/security/pod-security-standards |

---

## Appendix A: Course-to-Repository Mapping and Maintenance

| Chapters | Repository assets | Repository documents |
| --- | --- | --- |
| 1–3 | `infra/*.tf`, `infra/workflows/submit_batch.yaml` | README architecture and directory-structure sections |
| 4 | `charts/clickhouse/**` | README production-deployment differences, docs/security.md §3 |
| 5 | `infra/iam.tf`, `infra/storage.tf`, `scripts/bootstrap.sh` | docs/security.md §5, docs/operations.md §5 |
| 6 | `infra/storage.tf` | docs/operations.md §3 |
| 7 | `infra/monitoring.tf`, `charts/clickhouse/templates/podmonitoring.yaml` | docs/operations.md §1–§2, §7 |
| 8 | `scripts/pin-images.py`, `scripts/check-images.py`, `.github/workflows/ci.yml` | docs/security.md §2, §6, §7 |
| 9 | `Makefile`, `infra/variables.tf` | docs/operations.md §8 |
| 10 | `infra/orchestration.tf`, `infra/workflows/submit_batch.yaml` | docs/operations.md §4.4, §7.5 |
| 11 | everything | docs/security.md §6 |

**Maintenance convention**: whenever `infra/`, `charts/`, or `scripts/` change in ways that affect diagrams, commands, the IAM matrix, cost structure, or troubleshooting, update the matching chapter in the same PR and keep `make test`, `make lint`, and `make cve` green. This course reflects the repository at the time of writing (Terraform provider locked at 6.50.0, chart 0.1.0 / appVersion 26.3, Dataproc runtime 2.3); if it diverges from the repository, the repository wins — open a fix.

---

> End of course. Next steps: complete all Chapter 12 labs, then rehearse a "DLQ alert → locate → replay" and a "password rotation → rollback" in dev, and record the results in your ops notes.

