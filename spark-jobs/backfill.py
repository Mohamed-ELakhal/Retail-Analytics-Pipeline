"""
retail_backfill.py — Idempotent Spark backfill for Iceberg Silver + Gold tables.

Design decisions
----------------
1. Source of truth: Postgres (not Kafka).
   Kafka CDC topics may have gaps from the naming/heartbeat issues we fixed.
   Postgres is always consistent.

2. Deterministic event_id: f"{order_id}_{item_id}".
   Flink was changed to use the same formula (was random UUID).
   This makes MERGE INTO safe: re-running never duplicates rows.

3. Safety cutoff: only backfill rows where created_at < NOW() - SAFETY_MINS.
   Flink owns the last N minutes; Spark owns everything before that.
   No overlapping writes → no partition-level write conflicts.

4. MERGE INTO for idempotency:
   - Silver: match on event_id          (unique per order_item)
   - Gold:   match on (dt, store_id, category)

5. Local[2] Spark mode — no cluster needed for a batch backfill job.
   Two threads is enough for a single-node kind cluster.

6. Bronze is intentionally skipped.
   Flink handles bronze (raw CDC). Backfilling bronze from Postgres would
   lose CDC operation metadata (op, lsn, ts_ms) — meaningless without WAL.
   The point of bronze is the raw change event, not just the row values.

Usage (run via step-13-spark-backfill.sh):
    kubectl apply -f k8s/08-spark/spark-backfill-job.yaml
"""

import os
import sys
import logging
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    LongType, IntegerType, StringType, DoubleType, TimestampType
)

# ── Configuration (env-overridable) ──────────────────────────────────────────
CATALOG_URL   = os.getenv("CATALOG_URL",  "http://iceberg-rest-catalog.retail-analytics:8181")
WAREHOUSE     = os.getenv("WAREHOUSE",    "s3://retail-warehouse/iceberg")
MINIO_EP      = os.getenv("MINIO_EP",     "http://minio-nodeport.retail-analytics:9000")
MINIO_KEY     = os.getenv("MINIO_KEY",    "admin")
MINIO_SECRET  = os.getenv("MINIO_SECRET", "password123")
PG_HOST       = os.getenv("PG_HOST",      "postgres.retail-analytics")
PG_PORT       = os.getenv("PG_PORT",      "5432")
PG_DB         = os.getenv("PG_DB",        "retail_db")
PG_USER       = os.getenv("PG_USER",      "retail_user")
PG_PASS       = os.getenv("PG_PASS",      "retail_pass")
SAFETY_MINS           = int(os.getenv("SAFETY_MINS", "5"))
DRY_RUN               = os.getenv("DRY_RUN", "false").lower() == "true"
# Iceberg merge isolation level for tables that receive concurrent Flink writes.
# "snapshot" validates key-level conflicts only (not file presence), preventing
# false ValidationException when Flink appends new files mid-Spark-scan.
# Safe here because Flink appends new event_ids only; Spark merges old ones.
MERGE_ISOLATION_LEVEL = os.getenv("MERGE_ISOLATION_LEVEL", "snapshot")

PG_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("retail-backfill")


# ── Spark session ─────────────────────────────────────────────────────────────
def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("retail-backfill")
        .master("local[2]")
        # Iceberg extensions — enables MERGE INTO, CREATE TABLE ... USING iceberg, etc.
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        # Register the REST catalog under the name "retail_catalog"
        # (matches the catalog name used in Flink — same tables, same files)
        .config("spark.sql.catalog.retail_catalog",
                "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.retail_catalog.type",        "rest")
        .config("spark.sql.catalog.retail_catalog.uri",         CATALOG_URL)
        .config("spark.sql.catalog.retail_catalog.warehouse",   WAREHOUSE)
        .config("spark.sql.catalog.retail_catalog.io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.retail_catalog.s3.endpoint", MINIO_EP)
        .config("spark.sql.catalog.retail_catalog.s3.path-style-access", "true")
        # S3A filesystem config for direct MinIO reads/writes
        .config("spark.hadoop.fs.s3a.endpoint",            MINIO_EP)
        .config("spark.hadoop.fs.s3a.access.key",          MINIO_KEY)
        .config("spark.hadoop.fs.s3a.secret.key",          MINIO_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access",   "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        # Disable SSL for MinIO (no cert in dev)
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        # Reduce Spark chattiness
        .config("spark.sql.adaptive.enabled",              "true")
        .config("spark.sql.shuffle.partitions",            "4")
        .config("spark.driver.memory",                     "2500m")
        .getOrCreate()
    )


# ── Isolation level setup ─────────────────────────────────────────────────────
def set_isolation_levels(spark: SparkSession) -> None:
    """
    Set write.merge.isolation-level on all tables that receive concurrent writes
    from Flink. Must be called once per session before any MERGE INTO.

    Without this, Iceberg's default SERIALIZABLE isolation raises:
      ValidationException: Found conflicting files that can contain records
      matching true: [s3://retail-warehouse/iceberg/silver/...]
    whenever Flink appends a new parquet file while Spark's MERGE scan is
    in progress — even though the files contain entirely disjoint event_ids.

    "snapshot" isolation checks whether any row in the new files matches the
    MERGE key predicate. Since Flink only appends rows with event_time_ms >
    cutoff and Spark only merges rows with event_time_ms < cutoff, the answer
    is always "no conflict" and the MERGE proceeds cleanly.

    ALTER TABLE is idempotent — safe to run on every job invocation.
    """
    tables = [
        "retail_catalog.silver.sales_enriched",
        "retail_catalog.gold.daily_store_metrics",
    ]
    for tbl in tables:
        try:
            spark.sql(f"""
                ALTER TABLE {tbl}
                SET TBLPROPERTIES (
                    'write.merge.isolation-level' = '{MERGE_ISOLATION_LEVEL}'
                )
            """)
            log.info(f"[init] {tbl}: isolation-level={MERGE_ISOLATION_LEVEL}")
        except Exception as e:
            # Table may not exist yet on very first run — backfill_silver will
            # create it via the Iceberg catalog; re-run will set the property.
            log.warning(f"[init] Could not set isolation level on {tbl}: {e}")


# ── Postgres reader ───────────────────────────────────────────────────────────
def read_pg(spark: SparkSession, table: str):
    return (
        spark.read.format("jdbc")
        .option("url",      PG_URL)
        .option("dbtable",  table)
        .option("user",     PG_USER)
        .option("password", PG_PASS)
        .option("driver",   "org.postgresql.Driver")
        # fetchsize avoids OOM on large tables
        .option("fetchsize", "10000")
        .load()
    )


# ── Silver backfill ───────────────────────────────────────────────────────────
def backfill_silver(spark: SparkSession, cutoff: datetime) -> int:
    """
    Join orders + order_items + products + stores → produce EnrichedSale rows.
    MERGE INTO silver.sales_enriched on event_id.
    Returns row count written.
    """
    log.info(f"[silver] Reading Postgres tables (cutoff={cutoff.isoformat()})")

    orders      = read_pg(spark, "orders")
    order_items = read_pg(spark, "order_items")
    products    = read_pg(spark, "products")
    stores      = read_pg(spark, "stores")

    # Safety cutoff: only rows Flink hasn't processed yet
    cutoff_ts = cutoff.replace(tzinfo=None)  # Postgres TIMESTAMP is tz-naive
    orders_safe = orders.filter(F.col("created_at") < F.lit(cutoff_ts))

    log.info(f"[silver] Orders before cutoff: {orders_safe.count()}")

    # Build deterministic event_id matching Flink's formula: "{order_id}_{item_id}"
    silver = (
        order_items.alias("oi")
        .join(
            orders_safe.alias("o"),
            F.col("oi.order_id") == F.col("o.order_id"),
            "inner"
        )
        .join(
            products.alias("p"),
            F.col("oi.product_id") == F.col("p.product_id"),
            "inner"
        )
        .join(
            stores.alias("s"),
            F.col("o.store_id") == F.col("s.store_id"),
            "inner"
        )
        .select(
            # Deterministic key — same formula as Flink transformers.py
            F.concat(
                F.col("oi.order_id").cast("string"),
                F.lit("_"),
                F.col("oi.item_id").cast("string")
            ).alias("event_id"),

            F.col("oi.order_id").cast(LongType()).alias("order_id"),
            F.col("oi.item_id").cast(LongType()).alias("item_id"),
            F.col("o.store_id").cast(LongType()).alias("store_id"),
            F.col("s.store_name"),
            F.col("s.region"),
            F.col("s.store_type"),
            F.col("o.customer_id").cast(LongType()).alias("customer_id"),
            F.col("o.channel"),
            F.col("oi.product_id").cast(LongType()).alias("product_id"),
            F.col("p.sku"),
            F.col("p.product_name"),
            F.col("p.category"),
            F.col("p.subcategory"),
            F.col("p.brand"),
            F.col("oi.quantity").cast(IntegerType()).alias("quantity"),
            F.col("oi.unit_price").cast(DoubleType()).alias("unit_price"),
            F.col("oi.discount_pct").cast(DoubleType()).alias("discount_pct"),
            F.col("oi.line_total").cast(DoubleType()).alias("line_total"),
            F.col("o.status").alias("order_status"),
            # event_time_ms: use order created_at as epoch millis
            (F.unix_timestamp(F.col("o.created_at")) * 1000)
                .cast(LongType()).alias("event_time_ms"),
            F.date_format(F.col("o.created_at"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
                .alias("event_time_iso"),
            # processing_ts: current batch execution time
            F.lit(int(datetime.now(timezone.utc).timestamp() * 1000))
                .cast(LongType()).alias("processing_ts"),
        )
        # Drop cancelled orders — mirrors Flink's FilterActiveSales
        .filter(F.col("order_status").isin("confirmed", "shipped", "delivered", "pending"))
    )

    row_count = silver.count()
    log.info(f"[silver] Rows to write: {row_count}")

    if DRY_RUN:
        log.info("[silver] DRY_RUN=true — skipping write")
        silver.show(5, truncate=True)
        return row_count

    silver.createOrReplaceTempView("silver_source")

    # Idempotent MERGE INTO — safe to re-run any number of times
    # WHEN MATCHED: update all fields (handles status changes, price corrections)
    # WHEN NOT MATCHED: insert new rows
    spark.sql("""
        MERGE INTO retail_catalog.silver.sales_enriched t
        USING silver_source s
        ON t.event_id = s.event_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    log.info(f"[silver] ✓ MERGE INTO complete ({row_count} rows)")
    return row_count


# ── Gold backfill ─────────────────────────────────────────────────────────────
def backfill_gold(spark: SparkSession, cutoff: datetime) -> int:
    """
    Aggregate silver.sales_enriched by (dt, store_id, category).
    MERGE INTO gold.daily_store_metrics on (dt, store_id, category).

    Reads from Iceberg silver (not Postgres) so Gold exactly reflects
    what's in Silver — including any earlier Flink writes.
    """
    log.info("[gold] Aggregating from silver.sales_enriched")

    # Read directly from Iceberg silver — includes both Spark backfill and Flink rows
    silver_iceberg = spark.table("retail_catalog.silver.sales_enriched")

    cutoff_ms = int(cutoff.timestamp() * 1000)
    silver_safe = silver_iceberg.filter(F.col("event_time_ms") < cutoff_ms)

    gold = (
        silver_safe
        .withColumn("dt", F.from_unixtime(F.col("event_time_ms") / 1000, "yyyy-MM-dd"))
        .groupBy(
            F.col("dt"),
            F.col("store_id"),
            F.col("store_name"),
            F.col("region"),
            F.col("store_type"),
            F.col("category"),
        )
        .agg(
            F.sum("line_total").cast(DoubleType()).alias("total_revenue"),
            F.sum("quantity").cast(LongType()).alias("total_quantity"),
            F.countDistinct("order_id").cast(LongType()).alias("order_count"),
            F.avg("line_total").cast(DoubleType()).alias("avg_order_value"),
            # window_start/end: min/max event time within each day bucket
            F.date_format(
                F.from_unixtime(F.min("event_time_ms") / 1000),
                "yyyy-MM-dd HH:mm:ss"
            ).alias("window_start"),
            F.date_format(
                F.from_unixtime(F.max("event_time_ms") / 1000),
                "yyyy-MM-dd HH:mm:ss"
            ).alias("window_end"),
        )
    )

    row_count = gold.count()
    log.info(f"[gold] Rows to write: {row_count}")

    if DRY_RUN:
        log.info("[gold] DRY_RUN=true — skipping write")
        gold.show(5, truncate=True)
        return row_count

    gold.createOrReplaceTempView("gold_source")

    # Composite key: (dt, store_id, category) — matches Iceberg PRIMARY KEY
    spark.sql("""
        MERGE INTO retail_catalog.gold.daily_store_metrics t
        USING gold_source s
        ON  t.dt       = s.dt
        AND t.store_id  = s.store_id
        AND t.category  = s.category
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    log.info(f"[gold] ✓ MERGE INTO complete ({row_count} rows)")
    return row_count


# ── Row count reporter ────────────────────────────────────────────────────────
def report_counts(spark: SparkSession):
    log.info("─" * 60)
    log.info("Final Iceberg table row counts:")
    for tbl in [
        "retail_catalog.bronze.orders_raw",
        "retail_catalog.silver.sales_enriched",
        "retail_catalog.gold.daily_store_metrics",
    ]:
        try:
            n = spark.table(tbl).count()
            log.info(f"  {tbl:<45} {n:>8,} rows")
        except Exception as e:
            log.warning(f"  {tbl}: could not count — {e}")

    # Sample from silver to show Spark + Flink rows coexist
    log.info("\nSilver sample (5 rows):")
    try:
        spark.table("retail_catalog.silver.sales_enriched") \
            .select("event_id", "store_name", "product_name", "category",
                    "line_total", "event_time_iso") \
            .orderBy("event_time_iso") \
            .show(5, truncate=60)
    except Exception as e:
        log.warning(f"  Could not sample silver: {e}")

    log.info("\nGold sample (5 rows):")
    try:
        spark.table("retail_catalog.gold.daily_store_metrics") \
            .select("dt", "store_name", "category", "total_revenue",
                    "order_count") \
            .orderBy("dt", "total_revenue", ascending=[True, False]) \
            .show(5, truncate=40)
    except Exception as e:
        log.warning(f"  Could not sample gold: {e}")


# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=SAFETY_MINS)

    log.info("=" * 60)
    log.info("Retail Analytics — Spark Iceberg Backfill")
    log.info("=" * 60)
    log.info(f"  Catalog:      {CATALOG_URL}")
    log.info(f"  Warehouse:    {WAREHOUSE}")
    log.info(f"  Postgres:     {PG_URL}")
    log.info(f"  Safety gap:   {SAFETY_MINS} minutes")
    log.info(f"  Cutoff:       {cutoff.isoformat()}")
    log.info(f"  Dry run:      {DRY_RUN}")
    log.info("=" * 60)

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    set_isolation_levels(spark)

    try:
        silver_rows = backfill_silver(spark, cutoff)
        gold_rows   = backfill_gold(spark, cutoff)
        report_counts(spark)

        log.info("=" * 60)
        log.info(f"Backfill complete — silver: {silver_rows:,}  gold: {gold_rows:,}")
        log.info("=" * 60)
    except Exception as e:
        log.error(f"Backfill failed: {e}", exc_info=True)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()