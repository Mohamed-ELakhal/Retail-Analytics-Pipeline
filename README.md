# Retail Analytics Pipeline

> **Production-grade real-time data lakehouse** on a local Kubernetes cluster — Postgres CDC → Kafka → PyFlink → Apache Iceberg + ClickHouse → Superset/Trino + Prometheus/Grafana. One-command deployment. Dual backfill architectures (Lambda & Kappa).

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Step-by-Step Deployment](#step-by-step-deployment)
- [Backfill Architectures](#backfill-architectures)
- [Service Endpoints](#service-endpoints)
- [Pipeline Internals](#pipeline-internals)
- [State & Fault Tolerance](#state--fault-tolerance)
- [Configuration Reference](#configuration-reference)
- [Cleanup](#cleanup)
- [Troubleshooting](#troubleshooting)

---

## Overview

This pipeline demonstrates a complete **modern data lakehouse** pattern running entirely on a local `kind` (Kubernetes-in-Docker) cluster on a single EC2 instance. It ingests retail transactional data from Postgres via Change Data Capture, streams it through Apache Flink for stateful enrichment, materialises it into Apache Iceberg tables (Bronze → Silver → Gold), and serves it to analysts via ClickHouse, Trino, and Apache Superset.

**Key capabilities:**

- Real-time CDC ingestion from Postgres using Debezium (WAL-based, zero-latency)
- Stateful stream enrichment with 3-layer dimension joins (product, store, order)
- Exactly-once Iceberg writes via Flink two-phase commit
- Dual backfill modes: Spark Lambda batch or Flink Kappa replay from Kafka
- End-to-end validation suite (13 checks) with architecture-aware assertions
- Full observability: Prometheus scraping 25 targets, pre-configured Grafana dashboards

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│                        Retail Analytics Pipeline — Data Flow                        │
└─────────────────────────────────────────────────────────────────────────────────────┘

  ┌───────────────┐     WAL/CDC      ┌──────────────────────────────────────────────┐
  │   Postgres    │ ─────────────►  │                Apache Kafka (KRaft)           │
  │  (orders,     │  (Debezium /    │                                                │
  │  order_items, │   Kafka Connect) │  retail.postgres.orders.cdc        (partitions=3)
  │  products,    │                  │  retail.postgres.order_items.cdc   (partitions=3)
  │  stores,      │                  │  retail.postgres.products.cdc      (partitions=1)
  │  customers)   │                  │  retail.postgres.stores.cdc        (partitions=1)
  └───────────────┘                  │  retail.events.sales               (enriched)
         ▲                           │  retail.agg.sales-1min             (aggregated)
         │ writes                    └──────────────────────────────────────────────┘
  ┌──────┴────────┐                                    │
  │ Data Generator│                                    │ consume (earliest/latest)
  │ (Kubernetes   │                                    ▼
  │  Deployment)  │            ┌───────────────────────────────────────────────┐
  └───────────────┘            │                  Apache Flink                 │
                               │                                               │
                               │  ┌─────────────────────────────────────────┐ │
                               │  │  Parse Debezium envelopes                │ │
                               │  │  (CDC op: r/c/u/d → typed domain objs)  │ │
                               │  └────────────────┬────────────────────────┘ │
                               │                   │                           │
                               │         ┌─────────▼──────────┐               │
                               │         │   Bronze Sink       │               │
                               │         │  (raw CDC, append)  │               │
                               │         └─────────────────────┘               │
                               │                   │                           │
                               │  ┌────────────────▼────────────────────────┐ │
                               │  │   Stateful Dimension Enrichment          │ │
                               │  │   ├─ ProductDimEnricher  (ValueState)    │ │
                               │  │   ├─ StoreDimEnricher    (ValueState)    │ │
                               │  │   └─ OrderEnricher       (ValueState     │ │
                               │  │                           + ListState)   │ │
                               │  └────────────────┬────────────────────────┘ │
                               │                   │                           │
                               │  ┌────────────────▼────────────────────────┐ │
                               │  │   Silver Stream  (FilterActiveSales)     │ │
                               │  └────────┬────────────────────┬────────────┘ │
                               │           │                    │              │
                               │  ┌────────▼──────┐   ┌────────▼──────────┐  │
                               │  │  Silver Sink  │   │  Kafka Sink       │  │
                               │  │  (Iceberg 2PC)│   │  retail.events    │  │
                               │  │  EXACTLY_ONCE │   │  .sales           │  │
                               │  └───────────────┘   └────────┬──────────┘  │
                               │                               │              │
                               │  ┌────────────────────────────▼────────────┐ │
                               │  │  1-Min Tumbling Window Aggregation       │ │
                               │  │  (revenue, units, orders per store/cat)  │ │
                               │  └────────────┬──────────────────┬──────────┘ │
                               │              │                  │             │
                               │   ┌──────────▼────────┐  ┌────▼──────────┐  │
                               │   │  Gold Sink        │  │  Kafka Sink   │  │
                               │   │  (Iceberg 2PC     │  │  retail.agg   │  │
                               │   │   1-day tumbling) │  │  .sales-1min  │  │
                               │   └───────────────────┘  └───────────────┘  │
                               └───────────────────────────────────────────────┘
                                                                │
                                        ┌───────────────────────────────────────┐
                                        │         Apache Iceberg (REST Catalog)  │
                                        │                                        │
                                        │  bronze.orders_raw    (CDC append)    │
                                        │  silver.sales_enriched                │
                                        │  gold.daily_store_metrics             │
                                        │                                        │
                                        │  Storage: MinIO (S3-compatible)       │
                                        │  Catalog:  REST → PostgreSQL metadata │
                                        └──────────────┬────────────────────────┘
                                                       │
                               ┌───────────────────────┼────────────────────────┐
                               │                       │                        │
                    ┌──────────▼────────┐   ┌──────────▼────────┐   ┌──────────▼───────┐
                    │    ClickHouse     │   │     Trino          │   │  Apache Superset  │
                    │  (real-time OLAP) │   │  (Iceberg queries) │   │   (dashboards)    │
                    │  retail.agg.      │   │  SELECT * FROM     │   │                  │
                    │  sales-1min →     │   │  iceberg.silver    │   │                  │
                    │  sales_1min table │   │  .sales_enriched   │   │                  │
                    └───────────────────┘   └────────────────────┘   └──────────────────┘

                               ┌──────────────────────────────────┐
                               │       Observability              │
                               │  Prometheus (25 scrape targets)  │
                               │  Grafana (ClickHouse + Prom DSes)│
                               └──────────────────────────────────┘

  ┌────────────────────────────────────────────────────────────────────────────────────┐
  │                          Backfill Architectures (Step 12)                          │
  │                                                                                    │
  │  Lambda  Spark (local[2]) ──JDBC──► Postgres ──MERGE INTO──► Iceberg silver/gold   │
  │                                                                                    │
  │  Kappa   Reset Flink consumer group offsets to earliest ──► Flink replays all CDC  │
  │          events through same pipeline ──► Iceberg silver/gold populated from Kafka  │
  └────────────────────────────────────────────────────────────────────────────────────┘
```

---

## Tech Stack

| Layer | Technology | Role |
|---|---|---|
| **Ingestion** | Debezium 2.x + Kafka Connect | Postgres WAL → Kafka CDC |
| **Message Bus** | Apache Kafka 3.x (KRaft, Strimzi) | Durable event log, 7-day retention |
| **Stream Processing** | Apache Flink 1.18 (PyFlink) | Stateful enrichment, windowing, exactly-once |
| **Data Lake Storage** | Apache Iceberg (REST catalog) | Bronze / Silver / Gold table format |
| **Object Storage** | MinIO (S3-compatible) | Iceberg data + Flink checkpoints |
| **OLAP (real-time)** | ClickHouse | Sub-second aggregation from Kafka |
| **OLAP (ad-hoc)** | Trino | SQL-on-Iceberg for analytical queries |
| **Backfill (Lambda)** | Apache Spark 3.4 (local[2]) | Idempotent MERGE INTO from Postgres |
| **Visualisation** | Apache Superset | Self-service dashboards |
| **Orchestration** | Kubernetes (kind) | All components as pods/deployments |
| **Operators** | Strimzi (Kafka), Flink K8s Operator, MinIO Operator | CRD-driven lifecycle |
| **Observability** | Prometheus + Grafana | Metrics, scrape targets, dashboards |
| **Schema Registry** | Confluent Schema Registry (compatible) | Avro schema management |
| **Source DB** | Postgres 14 (wal_level=logical) | Transactional source of truth |

---

## Project Structure

```
retail-analytics-pipeline/
├── startup.sh                          # One-command orchestrator (13 steps, idempotent)
├── cleanup.sh                          # Teardown — light (namespace) or full (cluster)
│
├── data-generator/
│   ├── Dockerfile
│   ├── generator.py                    # Generates orders/items to Postgres continuously
│   └── requirements.txt
│
├── flink-jobs/
│   ├── Dockerfile                      # PyFlink + Iceberg + Kafka connector JARs
│   ├── core-site.xml                   # Hadoop S3A config for MinIO
│   ├── models.py                       # CDCEnvelope, Order, OrderItem, Product, Store, SaleEvent
│   ├── retail_job.py                   # Main Flink job — sources, sinks, job topology
│   └── transformers.py                 # ParseCDC, ProductDimEnricher, OrderEnricher,
│                                       # StoreDimEnricher, SalesWindowAgg
│
├── k8s/
│   ├── 00-cluster/                     # kind cluster config, namespace, RBAC, secrets
│   ├── 01-postgres/                    # Postgres deployment + init scripts
│   ├── 02-minio/                       # MinIO tenant + nodeport services
│   ├── 03-kafka/                       # KafkaNodePool, Kafka (KRaft), topics, Connect
│   ├── 04-flink/                       # FlinkDeployment CRD, Hadoop ConfigMap,
│   │                                   # Iceberg REST catalog deployment
│   ├── 05-clickhouse/                  # ClickHouse + data generator deployment
│   ├── 06-superset/                    # Superset + Trino
│   ├── 07-monitoring/                  # Prometheus + Grafana
│   └── 08-spark/                       # Spark backfill CronJob (Lambda mode only)
│
├── scripts/
│   ├── step-01-install-prerequisites.sh
│   ├── step-02-preflight-checks.sh
│   ├── step-03-create-cluster.sh
│   ├── step-04-install-operators.sh    # Strimzi, Flink K8s Operator, MinIO Operator
│   ├── step-05-deploy-storage.sh       # MinIO buckets + Postgres tables
│   ├── step-06-deploy-kafka.sh         # Kafka cluster + Schema Registry + Kafka UI
│   ├── step-07-deploy-debezium.sh      # Kafka Connect + Debezium CDC connector
│   ├── step-08-build-images.sh         # Build + kind-load all 3 Docker images
│   ├── step-09-deploy-flink.sh         # Iceberg catalog + FlinkDeployment CRD
│   ├── step-10-deploy-olap.sh          # ClickHouse + Trino + Superset
│   ├── step-11-deploy-monitoring.sh    # Prometheus + Grafana
│   ├── step-12-deploy-spark.sh         # Lambda path: Spark backfill CronJob
│   ├── step-12-flink-replay.sh         # Kappa path: consumer group reset + Flink replay
│   └── step-13-e2e-validate.sh         # 13-check end-to-end validation suite
│
└── spark-jobs/
    ├── Dockerfile
    └── backfill.py                     # Idempotent MERGE INTO silver + gold (Lambda)
```

---

## Prerequisites

| Requirement | Minimum | Notes |
|---|---|---|
| OS | Ubuntu 22.04 | Tested on AWS EC2 |
| Instance type | t3.xlarge (4 vCPU, 16 GB RAM) | 14 GB RAM observed in testing |
| Disk | 30 GB free | ~10 GB images + Iceberg data |
| Docker | 24+ | Daemon must be running |
| kubectl | 1.27+ | Auto-installed by step 1 |
| kind | 0.22+ | Auto-installed by step 1 |
| Helm | 3.12+ | Auto-installed by step 1 |
| Python | 3.10+ | For validation scripts |

All tools are installed automatically by `step-01-install-prerequisites.sh`.

---

## Quick Start

```bash
# Clone the repository
git clone <repo-url> retail-analytics-pipeline
cd retail-analytics-pipeline

# Full deployment — interactive backfill architecture selection at step 12
./startup.sh

# OR — non-interactive with architecture pre-selected
./startup.sh --kappa    # Flink Kappa replay (recommended — single code path)
./startup.sh --lambda   # Spark Lambda batch (recommended for production)

# Resume from a specific step after a failure
./startup.sh --from 9

# Run only specific steps
./startup.sh --steps 7,8
```

Total deployment time: **~20 minutes** on a t3.xlarge.

---

## Step-by-Step Deployment

| Step | Name | What Happens |
|---|---|---|
| 1 | Install prerequisites | Installs docker, kubectl, helm, kind, curl, python3 |
| 2 | Pre-flight checks | Validates RAM, disk, ports, Docker daemon |
| 3 | Create kind cluster | 1 control-plane + 2 workers; namespace, RBAC, secrets |
| 4 | Install operators | Strimzi (Kafka), Flink Kubernetes Operator, MinIO Operator |
| 5 | Deploy MinIO + Postgres | MinIO tenant (3 buckets), Postgres with init scripts |
| 6 | Deploy Kafka + Connect | KRaft Kafka (3 brokers), 12 topics, Schema Registry, Kafka UI |
| 7 | Configure Debezium CDC | Kafka Connect + Debezium Postgres connector (initial snapshot) |
| 8 | Build images | `flink-jobs`, `generator`, `spark-backfill` → built + kind-loaded |
| 9 | Deploy Flink | Iceberg REST catalog + FlinkDeployment CRD (JM + TM) |
| 10 | Deploy OLAP stack | ClickHouse, Trino, Superset, data generator |
| 11 | Deploy monitoring | Prometheus (25 targets), Grafana (2 datasources) |
| 12 | Backfill (Lambda or Kappa) | Historical data loaded into Iceberg silver + gold |
| 13 | End-to-end validation | 13 automated checks across all components |

---

## Backfill Architectures

At step 12, you choose how historical data is loaded into Iceberg:

### Lambda Architecture (Spark batch)

```
Postgres ──JDBC──► Spark (local[2]) ──MERGE INTO──► Iceberg silver + gold
```

- Spark reads directly from Postgres via JDBC
- Deterministic `event_id = f"{order_id}_{item_id}"` makes MERGE INTO idempotent
- Safety cutoff: only backfills rows where `created_at < NOW() - 5 min` (Flink owns the tail)
- Bronze intentionally skipped — raw CDC metadata (op, lsn, ts_ms) is only meaningful from WAL
- Runs as a Kubernetes CronJob; re-runnable without duplicates

### Kappa Architecture (Flink replay)

```
Kafka earliest ──► Reset consumer group offsets ──► Flink re-processes all CDC ──► Iceberg
```

- Single code path: same Flink job handles both historical replay and live stream
- Consumer group offsets reset to `earliest` before Flink restarts
- Requires CDC events to still be in Kafka (7-day retention window)
- ListState buffer in `OrderEnricher` handles replay ordering skew (items arriving before parent orders)
- Convergence detected by: lag ≤ BASELINE or `lag ≤ 500 for 3 consecutive polls`

```bash
# Re-run Kappa backfill at any time
./startup.sh --from 12 --kappa

# Re-run Lambda backfill at any time
./startup.sh --from 12 --lambda
```

---

## Service Endpoints

All services are exposed as NodePorts on `localhost` after deployment:

| Service | URL | Credentials |
|---|---|---|
| Kafka UI | http://localhost:8080 | — |
| Schema Registry | http://localhost:8081 | — |
| Flink Web UI | http://localhost:8082 | — |
| Trino | http://localhost:8083 | — |
| Kafka Connect REST | http://localhost:8084 | — |
| Apache Superset | http://localhost:8088 | admin / admin |
| Apache Iceberg REST | http://localhost:8181 (internal) | — |
| MinIO Console | http://localhost:9001 | admin / password123 |
| MinIO S3 API | http://localhost:9000 | admin / password123 |
| Prometheus | http://localhost:9090 | — |
| Grafana | http://localhost:3000 | admin / admin |
| ClickHouse HTTP | http://localhost:8123 | — |
| Postgres | localhost:5432 | retail_user / retail_pass |

> **SSH port-forwarding required** when running on EC2:
> ```bash
> ssh -L 8080:localhost:8080 -L 8082:localhost:8082 -L 9001:localhost:9001 \
>     -L 8088:localhost:8088 -L 3000:localhost:3000 \
>     -i <key.pem> ubuntu@<ec2-ip>
> ```

---

## Pipeline Internals

### Flink Job Topology (`retail_job.py`)

```
KafkaSource (orders)    ──► ParseOrderCDC    ─┐
KafkaSource (items)     ──► ParseOrderItemCDC ─┼──► Enrich ──► FilterActiveSales
KafkaSource (products)  ──► ParseProductCDC  ─┤       │
KafkaSource (stores)    ──► ParseStoreCDC    ─┘       │
                                                       ├──► Bronze Iceberg sink
                                                       ├──► Silver Iceberg sink (2PC)
                                                       ├──► Kafka sink (retail.events.sales)
                                                       ├──► 1-min window agg
                                                       ├──► Gold Iceberg sink
                                                       └──► Kafka sink (retail.agg.sales-1min)
```

### Enrichment Chain (`transformers.py`)

**ProductDimEnricher** — `KeyedProcessFunction` keyed on `product_id`
- Maintains product dimension snapshot in `ValueState` (RocksDB)
- Product CDC events update state; order_item events look up state

**StoreDimEnricher** — `KeyedProcessFunction` keyed on `store_id`
- Same pattern as ProductDimEnricher for store dimensions

**OrderEnricher** — `KeyedProcessFunction` keyed on `order_id` with `ListState` buffer
- Handles Kappa replay ordering skew: items often arrive before parent orders
- Items added to `ListState` when order state absent; drained when order arrives
- 60-second processing-time timer fires for orphaned items (covers 36s Kafka disconnect window)

### Iceberg Table Layout

| Table | Namespace | Write Mode | Trigger |
|---|---|---|---|
| `orders_raw` | bronze | Append (raw CDC) | Every Flink checkpoint |
| `sales_enriched` | silver | MERGE by event_id | Every Flink checkpoint |
| `daily_store_metrics` | gold | MERGE by (dt, store_id, category) | 1-day tumbling window |

Checkpoints: interval=60s, timeout=300s, mode=EXACTLY\_ONCE, tolerable failures=5, backend=RocksDB.

---

## State & Fault Tolerance

| Guarantee | Mechanism |
|---|---|
| Exactly-once Iceberg writes | Flink IcebergSink with 2-phase commit (committer + writer) |
| Durable state | RocksDB state backend, checkpointed to `s3://retail-checkpoints/flink` |
| Idempotent backfill | Deterministic `event_id`, MERGE INTO on both silver and gold |
| Kafka resilience | `request.timeout.ms=120000`, `session.timeout.ms=60000` (survives broker load spikes) |
| Replay safety | Consumer group offsets only reset after all Flink pods fully terminate |
| Operator lifecycle | Strimzi (Kafka CRDs), Flink K8s Operator (FlinkDeployment CRD) |

---

## Configuration Reference

Key environment variables (set in `k8s/04-flink/flink-deployment.yaml`):

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BROKERS` | `retail-kafka-kafka-bootstrap.retail-analytics:9092` | Kafka bootstrap servers |
| `CHECKPOINT_INTERVAL_MS` | `60000` | Flink checkpoint interval |
| `PARALLELISM` | `2` | Flink job parallelism |
| `ALLOWED_LATENESS_S` | `120` | Window allowed lateness |
| `MINIO_ENDPOINT` | `http://minio-nodeport.retail-analytics:9000` | S3-compatible endpoint |
| `ICEBERG_REST_CATALOG_URI` | `http://iceberg-rest-catalog.retail-analytics:8181` | Iceberg REST catalog |

Resource allocations:

| Pod | CPU Request | CPU Limit | Memory Request | Memory Limit |
|---|---|---|---|---|
| Flink JobManager | 500m | 1000m | 1 Gi | 1.5 Gi |
| Flink TaskManager | 500m | 2000m | 2 Gi | 3 Gi |
| ClickHouse | 500m | — | 1 Gi | 2.5 Gi |
| Trino | 750m | — | 1.5 Gi | 3 Gi |
| Spark backfill | 250m | — | 2 Gi | 4 Gi |

---

## Cleanup

```bash
# Remove only the retail-analytics namespace (keeps kind cluster alive)
./cleanup.sh --mode light

# Destroy the entire kind cluster + all resources
./cleanup.sh --mode full
```

**Light mode** removes: namespace, cluster roles/bindings, Helm releases, mode file, MinIO operator namespace.

**Full mode** removes: kind cluster (all the above + Docker images loaded into nodes).

---

## Troubleshooting

### Flink TaskManager never becomes Ready
CPU contention on worker nodes. The TM requests 500m CPU. Check node pressure:
```bash
kubectl describe nodes | grep -A5 "Allocated resources"
```

### Kappa replay lag stays at 0 / `?%` displayed
The BASELINE\_LAG snapshot is taken at the wrong time (before Flink restart). The script re-snapshots topic end offsets after `FlinkDeployment: STABLE` to account for generator writes during the ~120s startup window.

### Iceberg gold table has 0 rows
`daily_store_metrics` uses a 1-day tumbling window — it emits at midnight. This is expected on day 1. Query silver directly for immediate results:
```sql
SELECT * FROM iceberg.silver.sales_enriched LIMIT 20;
```

### "Order metadata missing" warnings in Flink logs
During Kappa replay, items arrive before parent orders due to parallel topic replay. The `ListState` buffer in `OrderEnricher` queues items for up to 60 seconds while waiting for the order event. This is expected and self-correcting.

### Kafka Connect JMX MBean loop
Stale JMX from a previous connector registration. Restart the Connect pod:
```bash
kubectl rollout restart deployment/kafka-connect -n retail-analytics
```

### Step 10 retries with "AlreadyExists" for generator
Idempotency guard — the generator was already deployed. The step retries and detects the existing deployment on the second attempt. This is expected and resolves automatically.

### Trino cannot query Iceberg
Ensure the Iceberg REST catalog is running and the warehouse bucket exists in MinIO:
```bash
kubectl get pod -n retail-analytics -l app=iceberg-rest-catalog
```

### Full validation reference (step 13)
```
 [1]  Pod health — all 15 pods Running
 [2]  Postgres CDC — wal_level=logical, publication, row counts
 [3]  Debezium connector — state=RUNNING
 [4]  CDC topic message flow — orders + items topics populated
 [5]  Flink job status — 1 job RUNNING
 [6]  Enriched sales topic — retail.events.sales populated
 [7]  ClickHouse ingestion — sales_1min rows
 [8]  Iceberg REST catalog — bronze, silver, gold namespaces
 [9]  Trino → Iceberg connectivity — coordinator ready
[10]  Flink consumer lag — all groups caught up
[11]  Backfill check — architecture-aware (Lambda or Kappa)
[12]  Iceberg row counts — silver rows via Trino
```

---

## Quick SQL Reference

```sql
-- Trino: enriched sales
SELECT order_id, store_name, product_name, category, unit_price, quantity, total_amount
FROM iceberg.silver.sales_enriched
ORDER BY event_time DESC
LIMIT 20;

-- Trino: daily store performance (populated after midnight)
SELECT dt, store_name, total_revenue, total_orders, total_units
FROM iceberg.gold.daily_store_metrics
ORDER BY dt DESC, total_revenue DESC
LIMIT 20;

-- ClickHouse: real-time 1-min aggregates
SELECT window_start, store_id, category, total_revenue, order_count
FROM retail.sales_1min
ORDER BY window_start DESC
LIMIT 20;
```

---

## Consumer Groups

| Consumer Group | Kafka Topic |
|---|---|
| `flink-orders-cdc` | `retail.postgres.orders.cdc` |
| `flink-items-cdc` | `retail.postgres.order_items.cdc` |
| `flink-products-cdc` | `retail.postgres.products.cdc` |
| `flink-stores-cdc` | `retail.postgres.stores.cdc` |

---

## Kafka Topics

| Topic | Purpose | Partitions | Retention |
|---|---|---|---|
| `retail.postgres.orders.cdc` | Order CDC from Debezium | 3 | 7 days |
| `retail.postgres.order_items.cdc` | Order item CDC | 3 | 7 days |
| `retail.postgres.products.cdc` | Product dimension CDC | 1 | 7 days |
| `retail.postgres.stores.cdc` | Store dimension CDC | 1 | 7 days |
| `retail.postgres.customers.cdc` | Customer CDC | 1 | 7 days |
| `retail.events.sales` | Enriched sale events (Flink output) | 3 | 3 days |
| `retail.agg.sales-1min` | 1-min aggregates (→ ClickHouse) | 1 | 1 day |
| `retail.agg.store-metrics` | Store-level metrics | 1 | 1 day |
| `dead-letter` | Unparseable / failed events | 1 | 7 days |

---

*Built and tested on AWS EC2 t3.xlarge (eu-west-1), Ubuntu 22.04, kind v1.29.2*
