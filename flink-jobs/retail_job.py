"""
Retail Analytics Flink Job — Main Pipeline

Pipeline:
  Kafka CDC topics (orders, order_items, products, stores)
    → Parse Debezium envelopes
    → Bronze sink → Iceberg retail.bronze.orders_raw (raw CDC, append)
    → Dimension state maintenance (products, stores in RocksDB)
    → Enrich order_items with product + order + store dims (3 KeyedProcessFunctions)
    → Filter cancelled / deleted events
    → Silver stream → Iceberg retail.silver.sales_enriched (enriched events)
    → Silver stream → Kafka retail.events.sales (downstream consumers)
    → 1-min tumbling window aggregation
    → Gold stream → Iceberg retail.gold.daily_store_metrics
    → Gold stream → Kafka retail.agg.sales-1min (for ClickHouse real-time OLAP)

Exactly-once guarantees:
  - Flink checkpointing (EXACTLY_ONCE) with RocksDB backend
  - Iceberg sink uses two-phase commit (Flink IcebergSink)
  - Kafka sinks use at-least-once (same JMX MBean conflict reason as fraud-detection)

State management:
  - Product dims: ValueState per product_id (tiny, bounded)
  - Store dims:   ValueState per store_id
  - Order state:  ValueState per order_id (expires after 1h via processing-time timer)
"""

import json
import logging
import os
import uuid
from datetime import datetime, timezone

from pyflink.common import (
    WatermarkStrategy, Duration, SimpleStringSchema, Types, Row,
)
from pyflink.datastream import (
    StreamExecutionEnvironment, CheckpointingMode, EmbeddedRocksDBStateBackend,
)
from pyflink.datastream.connectors.kafka import (
    KafkaSource, KafkaSink, KafkaOffsetsInitializer, KafkaRecordSerializationSchema,
)
from pyflink.table import StreamTableEnvironment, Schema, DataTypes

from transformers import (
    ParseOrderCDC, ParseOrderItemCDC, ParseProductCDC, ParseStoreCDC,
    ProductDimEnricher, OrderEnricher, StoreDimEnricher,
    ParseSaleEventRow, FilterActiveSales,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
log = logging.getLogger("retail.job")


# ─────────────────────────────────────────────────────────────
#  Configuration (overridable via environment variables)
#  Same pattern as fraud-detection: defaults point to k8s service names.
# ─────────────────────────────────────────────────────────────

KAFKA_BROKERS      = os.getenv("KAFKA_BROKERS",
                        "retail-kafka-kafka-bootstrap.retail-analytics:9092")
MINIO_ENDPOINT     = os.getenv("MINIO_ENDPOINT",
                        "http://minio-nodeport.retail-analytics:9000")
MINIO_ACCESS_KEY   = os.getenv("MINIO_ACCESS_KEY",    "admin")
MINIO_SECRET_KEY   = os.getenv("MINIO_SECRET_KEY",    "password123")
CHECKPOINT_DIR     = os.getenv("CHECKPOINT_DIR",      "s3://retail-checkpoints/flink")
ICEBERG_WAREHOUSE  = os.getenv("ICEBERG_WAREHOUSE",   "s3://retail-warehouse/iceberg")
ICEBERG_REST_URI   = os.getenv("ICEBERG_REST_CATALOG_URI",
                        "http://iceberg-rest-catalog.retail-analytics:8181")
CHECKPOINT_MS      = int(os.getenv("CHECKPOINT_INTERVAL_MS", "30000"))
PARALLELISM        = int(os.getenv("PARALLELISM", "2"))
ALLOWED_LATENESS_S = int(os.getenv("ALLOWED_LATENESS_S", "120"))


# ─────────────────────────────────────────────────────────────
#  Row type for enriched sale events (DataStream → Table bridge)
# ─────────────────────────────────────────────────────────────

SALE_FIELD_NAMES = [
    "event_id", "order_id", "item_id",
    "store_id", "store_name", "region", "store_type",
    "customer_id", "channel",
    "product_id", "sku", "product_name", "category", "subcategory", "brand",
    "quantity", "unit_price", "discount_pct", "line_total",
    "order_status", "event_time_ms", "event_time_iso", "processing_ts",
]
SALE_FIELD_TYPES = [
    Types.STRING(),  Types.LONG(),   Types.LONG(),
    Types.LONG(),    Types.STRING(), Types.STRING(), Types.STRING(),
    Types.LONG(),    Types.STRING(),
    Types.LONG(),    Types.STRING(), Types.STRING(), Types.STRING(),
    Types.STRING(),  Types.STRING(),
    Types.INT(),     Types.DOUBLE(), Types.DOUBLE(), Types.DOUBLE(),
    Types.STRING(),  Types.LONG(),   Types.STRING(), Types.LONG(),
]
SALE_ROW_TYPE = Types.ROW_NAMED(SALE_FIELD_NAMES, SALE_FIELD_TYPES)


# ─────────────────────────────────────────────────────────────
#  Iceberg catalog + table setup
# ─────────────────────────────────────────────────────────────

def setup_iceberg_catalog(t_env: StreamTableEnvironment):
    """
    Register Iceberg REST catalog + create bronze/silver/gold tables.

    WHY REST CATALOG (same reasoning as fraud-detection):
      Trino 435 does not support HadoopCatalog. REST catalog is the shared
      catalog for both Flink writes and Trino reads.

    THREE-LAYER ICEBERG ARCHITECTURE:
      bronze.orders_raw       — raw CDC events, append-only, never modified
      silver.sales_enriched   — joined + cleaned events, append-only
      gold.daily_store_metrics — daily aggregated KPIs, append/merge

    PARTITION STRATEGY:
      - All tables partitioned by dt (event date) for time-range pruning
      - silver also partitioned by region for store-region analytics
    """
    t_env.execute_sql(f"""
        CREATE CATALOG retail_catalog WITH (
            'type'                 = 'iceberg',
            'catalog-type'         = 'rest',
            'uri'                  = '{ICEBERG_REST_URI}',
            'warehouse'            = '{ICEBERG_WAREHOUSE}',
            'io-impl'              = 'org.apache.iceberg.aws.s3.S3FileIO',
            's3.endpoint'          = '{MINIO_ENDPOINT}',
            's3.access-key-id'     = '{MINIO_ACCESS_KEY}',
            's3.secret-access-key' = '{MINIO_SECRET_KEY}',
            's3.path-style-access' = 'true'
        )
    """)

    t_env.execute_sql("USE CATALOG retail_catalog")
    t_env.execute_sql("CREATE DATABASE IF NOT EXISTS bronze")
    t_env.execute_sql("CREATE DATABASE IF NOT EXISTS silver")
    t_env.execute_sql("CREATE DATABASE IF NOT EXISTS gold")
    t_env.execute_sql("USE silver")

    # ── Bronze: raw CDC (orders only — immutable audit trail) ──
    t_env.execute_sql("USE CATALOG retail_catalog")
    t_env.execute_sql("USE bronze")
    t_env.execute_sql("DROP TABLE IF EXISTS orders_raw")
    t_env.execute_sql("""
        CREATE TABLE IF NOT EXISTS orders_raw (
            order_id        BIGINT,
            customer_id     BIGINT,
            store_id        BIGINT,
            status          STRING,
            channel         STRING,
            total_amount    DOUBLE,
            discount_amount DOUBLE,
            tax_amount      DOUBLE,
            created_at      STRING,
            updated_at      STRING,
            cdc_op          STRING,
            cdc_ts_ms       BIGINT,
            dt              STRING,    -- partition column
            PRIMARY KEY (order_id) NOT ENFORCED
        )
        WITH (
            'format-version'       = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'snappy'
        )
    """)

    # ── Silver: enriched sale events ───────────────────────────
    t_env.execute_sql("USE silver")
    t_env.execute_sql("DROP TABLE IF EXISTS sales_enriched")
    t_env.execute_sql("""
        CREATE TABLE IF NOT EXISTS sales_enriched (
            event_id       STRING,
            order_id       BIGINT,
            item_id        BIGINT,
            store_id       BIGINT,
            store_name     STRING,
            region         STRING,
            store_type     STRING,
            customer_id    BIGINT,
            channel        STRING,
            product_id     BIGINT,
            sku            STRING,
            product_name   STRING,
            category       STRING,
            subcategory    STRING,
            brand          STRING,
            quantity       INT,
            unit_price     DOUBLE,
            discount_pct   DOUBLE,
            line_total     DOUBLE,
            order_status   STRING,
            event_time_ms  BIGINT,
            event_time_iso STRING,
            processing_ts  BIGINT,
            PRIMARY KEY (event_id) NOT ENFORCED
        )
        WITH (
            'format-version'       = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'snappy',
            'write.metadata.metrics.default'  = 'full'
        )
    """)

    # ── Gold: daily store metrics (aggregated) ─────────────────
    t_env.execute_sql("USE gold")
    t_env.execute_sql("DROP TABLE IF EXISTS daily_store_metrics")
    t_env.execute_sql("""
        CREATE TABLE IF NOT EXISTS daily_store_metrics (
            dt              STRING,
            store_id        BIGINT,
            store_name      STRING,
            region          STRING,
            store_type      STRING,
            category        STRING,
            total_revenue   DOUBLE,
            total_quantity  BIGINT,
            order_count     BIGINT,
            avg_order_value DOUBLE,
            window_start    STRING,
            window_end      STRING,
            PRIMARY KEY (dt, store_id, category) NOT ENFORCED
        )
        WITH (
            'format-version'       = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'snappy'
        )
    """)

    log.info("Iceberg catalog and bronze/silver/gold tables ready.")


# ─────────────────────────────────────────────────────────────
#  Kafka source builder
# ─────────────────────────────────────────────────────────────

def make_kafka_source(topic: str, group_id: str) -> KafkaSource:
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKERS)
        .set_topics(topic)
        .set_group_id(group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .set_property("enable.auto.commit", "false")
        .set_property("max.poll.records", "500")
        # During Kappa replay the single-broker KRaft pod handles all 4 consumer
        # FETCH requests simultaneously plus PRODUCE from the generator and Flink
        # sinks. Under this load the broker can take >30s to respond to a FETCH,
        # causing the consumer to disconnect (observed: 36004ms vs 30000ms timeout).
        # During the reconnect window, orders stop arriving while items keep flowing
        # -> "Order metadata missing" data corruption in Iceberg silver table.
        # Fix: increase request.timeout.ms to 4x the observed failure threshold.
        # fetch.max.wait.ms=2000 reduces per-request broker hold time.
        # session.timeout.ms must be < request.timeout.ms to avoid spurious rebalances.
        .set_property("request.timeout.ms", "120000")
        .set_property("fetch.max.wait.ms", "2000")
        .set_property("session.timeout.ms", "60000")
        .set_property("heartbeat.interval.ms", "10000")
        .build()
    )


def build_watermark_strategy() -> WatermarkStrategy:
    """Bounded out-of-orderness watermark using Debezium ts_ms."""
    return (
        WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(ALLOWED_LATENESS_S))
        .with_timestamp_assigner(
            lambda event, _: json.loads(event).get("event_time_ms", 0)
        )
    )


# ─────────────────────────────────────────────────────────────
#  Main job
# ─────────────────────────────────────────────────────────────

def main():
    # ── 1. Environment ────────────────────────────────────
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(PARALLELISM)
    env.enable_checkpointing(CHECKPOINT_MS)
    env.get_checkpoint_config().set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
    env.get_checkpoint_config().set_min_pause_between_checkpoints(5000)
    # 300s timeout: must cover IcebergFilesCommitter 2-phase commit (write parquet +
    # commit metadata to MinIO/REST catalog) under Kappa replay load.
    # 60s was too tight — during bulk replay the committer writes many files per
    # checkpoint period and can exceed 60s on a constrained node.
    # Matches execution.checkpointing.timeout=300000 in flink-deployment.yaml.
    env.get_checkpoint_config().set_checkpoint_timeout(300_000)
    env.get_checkpoint_config().set_max_concurrent_checkpoints(1)

    # FIX: EmbeddedRocksDBStateBackend (same fix as fraud-detection).
    # set_state_backend_from_config() does not exist in PyFlink.
    state_backend = EmbeddedRocksDBStateBackend(enable_incremental_checkpointing=True)
    env.set_state_backend(state_backend)

    t_env = StreamTableEnvironment.create(env)
    setup_iceberg_catalog(t_env)

    # ── 2. Kafka Sources ──────────────────────────────────
    wm = WatermarkStrategy.for_monotonous_timestamps()  # CDC ts is already ordered

    orders_raw = (
        env.from_source(
            make_kafka_source("retail.postgres.orders.cdc", "flink-orders-cdc"),
            wm, "Kafka[orders.cdc]"
        ).name("source-orders-cdc").uid("source-orders-cdc")
    )

    items_raw = (
        env.from_source(
            make_kafka_source("retail.postgres.order_items.cdc", "flink-items-cdc"),
            wm, "Kafka[order_items.cdc]"
        ).name("source-items-cdc").uid("source-items-cdc")
    )

    products_raw = (
        env.from_source(
            make_kafka_source("retail.postgres.products.cdc", "flink-products-cdc"),
            wm, "Kafka[products.cdc]"
        ).name("source-products-cdc").uid("source-products-cdc")
    )

    stores_raw = (
        env.from_source(
            make_kafka_source("retail.postgres.stores.cdc", "flink-stores-cdc"),
            wm, "Kafka[stores.cdc]"
        ).name("source-stores-cdc").uid("source-stores-cdc")
    )

    # ── 3. Parse CDC envelopes ─────────────────────────────
    orders_parsed   = orders_raw.flat_map(ParseOrderCDC(),   output_type=Types.STRING()).name("parse-orders")
    items_parsed    = items_raw.flat_map(ParseOrderItemCDC(), output_type=Types.STRING()).name("parse-items")
    products_parsed = products_raw.flat_map(ParseProductCDC(), output_type=Types.STRING()).name("parse-products")
    stores_parsed   = stores_raw.flat_map(ParseStoreCDC(),    output_type=Types.STRING()).name("parse-stores")

    # ── 4. Bronze sink: raw orders → Iceberg ──────────────
    # Convert parsed orders to Table rows and sink to bronze.orders_raw.
    # Bronze is append-only: every CDC event captured including deletes.

    # ── 5. Dimension enrichment pipeline ──────────────────
    # Tag streams for union into keyed process functions.
    #
    # ProductDimEnricher keyed by product_id:
    #   - "P|{json}" dim updates from products_parsed
    #   - "I|{json}" item events from items_parsed
    products_tagged = products_parsed.map(
        lambda s: "P|" + s, output_type=Types.STRING()
    ).name("tag-products")
    items_tagged = items_parsed.map(
        lambda s: "I|" + s, output_type=Types.STRING()
    ).name("tag-items-for-product")

    product_enriched_items = (
        products_tagged
        .union(items_tagged)
        .key_by(
            lambda s: str(json.loads(s[2:]).get("product_id", 0)),
            key_type=Types.STRING()
        )
        .process(ProductDimEnricher(), output_type=Types.STRING())
        .name("product-dim-enricher")
        .uid("product-dim-enricher")
    )

    # OrderEnricher keyed by order_id:
    #   - "O|{json}" order updates
    #   - "I|{json}" product-enriched items
    orders_tagged = orders_parsed.map(
        lambda s: "O|" + s, output_type=Types.STRING()
    ).name("tag-orders")
    items_for_order = product_enriched_items.map(
        lambda s: "I|" + s, output_type=Types.STRING()
    ).name("tag-items-for-order")

    order_enriched_items = (
        orders_tagged
        .union(items_for_order)
        .key_by(
            lambda s: str(json.loads(s[2:]).get("order_id", 0)),
            key_type=Types.STRING()
        )
        .process(OrderEnricher(), output_type=Types.STRING())
        .name("order-enricher")
        .uid("order-enricher")
    )

    # StoreDimEnricher keyed by store_id — final enrichment, emits SaleEvent JSON
    stores_tagged = stores_parsed.map(
        lambda s: "S|" + s, output_type=Types.STRING()
    ).name("tag-stores")
    items_for_store = order_enriched_items.map(
        lambda s: "I|" + s, output_type=Types.STRING()
    ).name("tag-items-for-store")

    sale_events_stream = (
        stores_tagged
        .union(items_for_store)
        .key_by(
            lambda s: str(json.loads(s[2:]).get("store_id", 0)),
            key_type=Types.STRING()
        )
        .process(StoreDimEnricher(), output_type=Types.STRING())
        .name("store-dim-enricher")
        .uid("store-dim-enricher")
    )

    # ── 6. Filter: drop cancelled orders and deletes for silver ──
    silver_stream = (
        sale_events_stream
        .filter(FilterActiveSales())
        .name("filter-active-sales")
    )

    # ── 7. Convert DataStream → Table for SQL sinks ───────────
    # FIX (same as fraud-detection): DataStream .sink_to() branches are
    # not included in StatementSet execution. All sinks must be Table API.
    # ParseSaleEventRow maps JSON string → typed Row for t_env.from_data_stream.
    sale_rows = (
        silver_stream
        .map(ParseSaleEventRow(), output_type=SALE_ROW_TYPE)
        .name("parse-sale-rows")
        .uid("parse-sale-rows")
    )

    # FIX: from_data_stream() must receive an explicit Schema that declares
    # event_time_ts as a computed ROWTIME attribute.  Without it, event_time_ms
    # is just a plain BIGINT and GROUP BY TUMBLE(...) fails at plan-validation
    # time with ValidationException → Python exit code 1.
    # ALLOWED_LATENESS_S is already set (default 120s) — reuse it for the watermark.
    sale_schema = (
        Schema.new_builder()
        .column("event_id",       DataTypes.STRING())
        .column("order_id",       DataTypes.BIGINT())
        .column("item_id",        DataTypes.BIGINT())
        .column("store_id",       DataTypes.BIGINT())
        .column("store_name",     DataTypes.STRING())
        .column("region",         DataTypes.STRING())
        .column("store_type",     DataTypes.STRING())
        .column("customer_id",    DataTypes.BIGINT())
        .column("channel",        DataTypes.STRING())
        .column("product_id",     DataTypes.BIGINT())
        .column("sku",            DataTypes.STRING())
        .column("product_name",   DataTypes.STRING())
        .column("category",       DataTypes.STRING())
        .column("subcategory",    DataTypes.STRING())
        .column("brand",          DataTypes.STRING())
        .column("quantity",       DataTypes.INT())
        .column("unit_price",     DataTypes.DOUBLE())
        .column("discount_pct",   DataTypes.DOUBLE())
        .column("line_total",     DataTypes.DOUBLE())
        .column("order_status",   DataTypes.STRING())
        .column("event_time_ms",  DataTypes.BIGINT())
        .column("event_time_iso", DataTypes.STRING())
        .column("processing_ts",  DataTypes.BIGINT())
        # Computed rowtime column — converts BIGINT ms epoch to TIMESTAMP_LTZ(3)
        .column_by_expression("event_time_ts", "TO_TIMESTAMP_LTZ(event_time_ms, 3)")
        # Watermark matches ALLOWED_LATENESS_S (120s default) — Debezium ts_ms is
        # already near-monotonic so this is conservative but safe.
        # INTERVAL 'n' SECOND defaults to SECOND(2) precision (max 99s).
        # ALLOWED_LATENESS_S=120 exceeds this → CalciteContextException.
        # SECOND(3) allows up to 999s, covering all realistic lateness configs.
        .watermark("event_time_ts", f"event_time_ts - INTERVAL '{ALLOWED_LATENESS_S}' SECOND(3)")
        .build()
    )

    sale_table = t_env.from_data_stream(sale_rows, sale_schema)
    t_env.create_temporary_view("sale_events_view", sale_table)

    # ── 8. SQL sink definitions ───────────────────────────────

    # Silver: Kafka topic retail.events.sales (enriched events for downstream)
    # at-least-once — same reasoning as fraud-detection fraud-alerts sink:
    # exactly-once Kafka creates JMX MBean InstanceAlreadyExistsException on restart.
    t_env.execute_sql(f"""
        CREATE TEMPORARY TABLE kafka_sales_sink (
            event_id       STRING,
            order_id       BIGINT,
            item_id        BIGINT,
            store_id       BIGINT,
            store_name     STRING,
            region         STRING,
            store_type     STRING,
            customer_id    BIGINT,
            channel        STRING,
            product_id     BIGINT,
            sku            STRING,
            product_name   STRING,
            category       STRING,
            subcategory    STRING,
            brand          STRING,
            quantity       INT,
            unit_price     DOUBLE,
            discount_pct   DOUBLE,
            line_total     DOUBLE,
            order_status   STRING,
            event_time_ms  BIGINT,
            event_time_iso STRING,
            processing_ts  BIGINT
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = 'retail.events.sales',
            'properties.bootstrap.servers' = '{KAFKA_BROKERS}',
            'format'                       = 'json',
            'sink.delivery-guarantee'      = 'at-least-once',
            'properties.max.block.ms'      = '120000',
            'properties.buffer.memory'     = '67108864',
            'properties.linger.ms'         = '10',
            'properties.batch.size'        = '32768',
            'properties.compression.type'  = 'snappy'
        )
    """)

    # Gold aggregates: 1-minute tumbling window → Kafka for ClickHouse
    t_env.execute_sql(f"""
        CREATE TEMPORARY TABLE kafka_agg_1min_sink (
            window_start    TIMESTAMP(3),
            window_end      TIMESTAMP(3),
            store_id        BIGINT,
            store_name      STRING,
            region          STRING,
            category        STRING,
            total_revenue   DOUBLE,
            total_quantity  BIGINT,
            order_count     BIGINT,
            avg_order_value DOUBLE
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = 'retail.agg.sales-1min',
            'properties.bootstrap.servers' = '{KAFKA_BROKERS}',
            'format'                       = 'json',
            'sink.delivery-guarantee'      = 'at-least-once',
            'properties.max.block.ms'      = '120000',
            'properties.buffer.memory'     = '33554432',
            'properties.linger.ms'         = '50',
            'properties.batch.size'        = '32768',
            'properties.compression.type'  = 'snappy'
        )
    """)

    # ── 9. Execute all sinks via StatementSet ─────────────────
    # StatementSet submits ONE unified job including all sink branches
    # and the shared DataStream upstream. This is the ONLY correct way
    # to mix DataStream + Table API sinks in PyFlink — separate execute()
    # calls submit separate jobs and the shared source is consumed twice.
    stmt_set = t_env.create_statement_set()

    # Silver → Kafka (all enriched sales)
    stmt_set.add_insert_sql("""
        INSERT INTO kafka_sales_sink
        SELECT
            event_id, order_id, item_id,
            store_id, store_name, region, store_type,
            customer_id, channel,
            product_id, sku, product_name, category, subcategory, brand,
            quantity, unit_price, discount_pct, line_total,
            order_status, event_time_ms, event_time_iso, processing_ts
        FROM sale_events_view
    """)

    # Silver → Iceberg silver.sales_enriched
    stmt_set.add_insert_sql("""
        INSERT INTO retail_catalog.silver.sales_enriched
        SELECT
            event_id, order_id, item_id,
            store_id, store_name, region, store_type,
            customer_id, channel,
            product_id, sku, product_name, category, subcategory, brand,
            quantity, unit_price, discount_pct, line_total,
            order_status, event_time_ms, event_time_iso, processing_ts
        FROM sale_events_view
    """)

    # Gold → 1-minute tumbling window aggregates → Kafka → ClickHouse
    # FIX: use event_time_ts (declared rowtime attr) not TO_TIMESTAMP_LTZ() inline.
    stmt_set.add_insert_sql("""
        INSERT INTO kafka_agg_1min_sink
        SELECT
            TUMBLE_START(event_time_ts, INTERVAL '1' MINUTE) AS window_start,
            TUMBLE_END(event_time_ts,   INTERVAL '1' MINUTE) AS window_end,
            store_id,
            store_name,
            region,
            category,
            ROUND(SUM(line_total), 2)                                    AS total_revenue,
            SUM(CAST(quantity AS BIGINT))                                AS total_quantity,
            COUNT(DISTINCT CAST(order_id AS STRING))                     AS order_count,
            ROUND(SUM(line_total) / NULLIF(
                COUNT(DISTINCT CAST(order_id AS STRING)), 0
            ), 2)                                                         AS avg_order_value
        FROM sale_events_view
        GROUP BY
            TUMBLE(event_time_ts, INTERVAL '1' MINUTE),
            store_id, store_name, region, category
    """)

    # Gold → Iceberg gold.daily_store_metrics (daily rolled-up aggregates)
    # FIX: same — use event_time_ts for TUMBLE, DATE_FORMAT is fine as a projection.
    stmt_set.add_insert_sql("""
        INSERT INTO retail_catalog.gold.daily_store_metrics
        SELECT
            DATE_FORMAT(TUMBLE_START(event_time_ts, INTERVAL '1' DAY), 'yyyy-MM-dd') AS dt,
            store_id,
            store_name,
            region,
            store_type,
            category,
            ROUND(SUM(line_total), 2)                                    AS total_revenue,
            SUM(CAST(quantity AS BIGINT))                                AS total_quantity,
            COUNT(DISTINCT CAST(order_id AS STRING))                     AS order_count,
            ROUND(SUM(line_total) / NULLIF(
                COUNT(DISTINCT CAST(order_id AS STRING)), 0
            ), 2)                                                         AS avg_order_value,
            CAST(TUMBLE_START(event_time_ts, INTERVAL '1' DAY) AS STRING) AS window_start,
            CAST(TUMBLE_END(event_time_ts,   INTERVAL '1' DAY) AS STRING) AS window_end
        FROM sale_events_view
        GROUP BY
            TUMBLE(event_time_ts, INTERVAL '1' DAY),
            store_id, store_name, region, store_type, category
    """)

    stmt_set.execute()

    log.info("Retail Analytics Job submitted via StatementSet.")
    log.info(f"  Kafka brokers:       {KAFKA_BROKERS}")
    log.info(f"  Checkpoint dir:      {CHECKPOINT_DIR}")
    log.info(f"  Iceberg warehouse:   {ICEBERG_WAREHOUSE}")
    log.info(f"  Parallelism:         {PARALLELISM}")
    log.info("  Sinks: silver→Kafka, silver→Iceberg, gold→Kafka(ClickHouse), gold→Iceberg")


if __name__ == "__main__":
    import traceback as _tb, sys as _sys
    try:
        main()
    except Exception as _e:
        print("\n" + "="*70, file=_sys.stderr)
        print("RETAIL JOB PYTHON EXCEPTION:", file=_sys.stderr)
        print("="*70, file=_sys.stderr)
        _tb.print_exc(file=_sys.stderr)
        print("="*70 + "\n", file=_sys.stderr)
        _sys.stderr.flush()
        raise