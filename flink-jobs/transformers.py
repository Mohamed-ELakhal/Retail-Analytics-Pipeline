"""
Retail Analytics — Flink Stateful Transformation Functions

Transformation layers:
  1. CDCParser        — parses raw Debezium JSON into typed domain objects
  2. ProductDimEnricher  — KeyedProcessFunction enriching items with product dims
                          (dim table maintained in ValueState via CDC updates)
  3. StoreDimEnricher    — same pattern for store dimensions
  4. SaleEventBuilder   — assembles the final enriched SaleEvent from state
  5. SalesWindowAgg     — WindowFunction producing 1-min tumbling aggregates

Architecture note on dimension enrichment:
  We use per-key ValueState (keyed on product_id / store_id) to maintain
  dimension snapshots in RocksDB. When a product CDC event arrives it
  updates the state. When an order_item event arrives, we look up the state.
  This is a lightweight alternative to Flink broadcast state, which requires
  all dimension records to fit in JVM heap.
"""

import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Iterator, Optional, List, Tuple

from pyflink.common import Types, Row
from pyflink.datastream import RuntimeContext
from pyflink.datastream.state import ValueStateDescriptor, MapStateDescriptor, ListStateDescriptor
from pyflink.datastream.functions import (
    KeyedProcessFunction,
    MapFunction,
    FlatMapFunction,
    FilterFunction,
)

from models import CDCEnvelope, OrderItem, Order, Product, Store, SaleEvent, CDCOp

log = logging.getLogger("retail.transformers")


# ─────────────────────────────────────────────────────────────
#  CDC Parsers — convert raw Debezium JSON → typed domain objects
# ─────────────────────────────────────────────────────────────

class ParseOrderCDC(FlatMapFunction):
    """Parse raw Debezium order CDC events. Drops DELETE events for silver layer."""

    def flat_map(self, raw: str) -> Iterator[str]:
        try:
            envelope = CDCEnvelope.from_json(raw, "orders")
            order = Order.from_cdc(envelope)
            if order is None:
                return
            # Emit all ops (including deletes for bronze) as JSON
            d = {
                "order_id": order.order_id, "customer_id": order.customer_id,
                "store_id": order.store_id, "status": order.status,
                "channel": order.channel, "total_amount": order.total_amount,
                "discount_amount": order.discount_amount,
                "tax_amount": order.tax_amount,
                "created_at": order.created_at, "updated_at": order.updated_at,
                "cdc_op": order.cdc_op, "cdc_ts_ms": order.cdc_ts_ms,
            }
            yield json.dumps(d)
        except Exception as e:
            log.warning(f"Failed to parse order CDC: {e} | raw={raw[:200]}")


class ParseOrderItemCDC(FlatMapFunction):
    """Parse raw Debezium order_item CDC events."""

    def flat_map(self, raw: str) -> Iterator[str]:
        try:
            envelope = CDCEnvelope.from_json(raw, "order_items")
            item = OrderItem.from_cdc(envelope)
            if item is None:
                return
            d = {
                "item_id": item.item_id, "order_id": item.order_id,
                "product_id": item.product_id, "quantity": item.quantity,
                "unit_price": item.unit_price, "discount_pct": item.discount_pct,
                "line_total": item.line_total, "created_at": item.created_at,
                "cdc_op": item.cdc_op, "cdc_ts_ms": item.cdc_ts_ms,
            }
            yield json.dumps(d)
        except Exception as e:
            log.warning(f"Failed to parse order_item CDC: {e} | raw={raw[:200]}")


class ParseProductCDC(FlatMapFunction):
    """Parse product dimension CDC — all ops yielded for dim state maintenance."""

    def flat_map(self, raw: str) -> Iterator[str]:
        try:
            envelope = CDCEnvelope.from_json(raw, "products")
            product = Product.from_cdc(envelope)
            if product is None:
                return
            d = {
                "product_id": product.product_id, "sku": product.sku,
                "product_name": product.product_name, "category": product.category,
                "subcategory": product.subcategory, "brand": product.brand,
                "unit_cost": product.unit_cost, "unit_price": product.unit_price,
                "is_active": product.is_active,
                "cdc_op": envelope.op, "cdc_ts_ms": envelope.ts_ms,
            }
            yield json.dumps(d)
        except Exception as e:
            log.warning(f"Failed to parse product CDC: {e} | raw={raw[:200]}")


class ParseStoreCDC(FlatMapFunction):
    """Parse store dimension CDC."""

    def flat_map(self, raw: str) -> Iterator[str]:
        try:
            envelope = CDCEnvelope.from_json(raw, "stores")
            store = Store.from_cdc(envelope)
            if store is None:
                return
            d = {
                "store_id": store.store_id, "store_name": store.store_name,
                "city": store.city, "state": store.state,
                "country": store.country, "region": store.region,
                "store_type": store.store_type,
                "cdc_op": envelope.op, "cdc_ts_ms": envelope.ts_ms,
            }
            yield json.dumps(d)
        except Exception as e:
            log.warning(f"Failed to parse store CDC: {e} | raw={raw[:200]}")


# ─────────────────────────────────────────────────────────────
#  Dimension state maintenance + order item enrichment
# ─────────────────────────────────────────────────────────────

class ProductDimEnricher(KeyedProcessFunction):
    """
    Keyed by product_id.

    Two input stream types arrive at this operator (via a union/tagged approach):
      - Type "dim":  product CDC events → update ValueState with latest product snapshot
      - Type "item": order_item events  → look up state, emit enriched item JSON

    To distinguish them we prefix each message with a tag character:
      "P|{json}"  → product dim update
      "I|{json}"  → order item to enrich

    State: product snapshot in RocksDB ValueState (tiny, ~200 bytes per product).
    """

    def open(self, ctx: RuntimeContext):
        self.product_state = ctx.get_state(
            ValueStateDescriptor("product_dim", Types.STRING())
        )

    def process_element(self, value: str, ctx: KeyedProcessFunction.Context) -> Iterator[str]:
        tag, payload = value[0], value[2:]

        if tag == "P":
            # Product dim update — store latest snapshot in state
            self.product_state.update(payload)
            return

        # Order item — enrich with product dim from state
        item = json.loads(payload)
        product_raw = self.product_state.value()

        if product_raw:
            product = json.loads(product_raw)
            item.update({
                "sku":          product.get("sku", ""),
                "product_name": product.get("product_name", ""),
                "category":     product.get("category", ""),
                "subcategory":  product.get("subcategory", ""),
                "brand":        product.get("brand", ""),
            })
        else:
            # Product dim not yet loaded (late dim event) — use defaults
            item.update({
                "sku": f"UNKNOWN-{item.get('product_id', 0)}",
                "product_name": "Unknown Product",
                "category": "Unknown", "subcategory": "", "brand": "",
            })
            log.warning(
                f"Product dim missing for product_id={item.get('product_id')} "
                f"on item_id={item.get('item_id')} — using defaults"
            )

        yield json.dumps(item)

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
        pass


class OrderEnricher(KeyedProcessFunction):
    """
    Keyed by order_id.

    Joins order metadata (store_id, customer_id, channel, status)
    onto order items that have already been product-enriched.

    Input tag:
      "O|{json}"  → order CDC event (upsert to state)
      "I|{json}"  → product-enriched item → emit with order metadata attached

    State:
      order_state    — latest order snapshot (ValueState)
      pending_items  — items buffered when order hasn't arrived yet (ListState)

    REPLAY ORDERING PROBLEM:
      During Kappa replay, orders.cdc and order_items.cdc replay in parallel on
      independent Flink subtasks. There is no cross-topic ordering guarantee:
      an item event for order_id=X can arrive at the OrderEnricher BEFORE the
      order CDC event for X has been processed, even though orders were written
      to Postgres first.

      Without buffering, these items are emitted with store_id=0 / customer_id=0
      / channel=unknown — silent Iceberg data corruption that is hard to detect.

    FIX — timer-based retry buffer:
      When an item arrives with no order state, add it to pending_items and
      register a processing-time timer (RETRY_WAIT_MS = 10 000 ms).

      When a "O|" event arrives: update order state, then immediately drain any
      pending items using the now-available order metadata.

      When the retry timer fires: drain pending items. If order state is now
      available (the order arrived in the 10s window), emit enriched. If still
      missing, emit with safe defaults and a warning — the order CDC event for
      this order_id is genuinely missing from the topic (compaction or retention).

      Cleanup timers (1h) are registered with a sentinel flag stored alongside
      the order state so on_timer() can distinguish them from retry timers.
    """

    # How long to wait for an order CDC event before emitting with defaults.
    # 10s covers all realistic cross-topic replay skew at parallelism=2.
    RETRY_WAIT_MS = 60_000  # Must exceed request.timeout.ms/2 (observed disconnect: 36s)
    # Sentinel prefix stored in order_state when a cleanup timer is pending
    _CLEANUP_MARKER = "__cleanup__"

    def open(self, ctx: RuntimeContext):
        self.order_state = ctx.get_state(
            ValueStateDescriptor("order_snapshot", Types.STRING())
        )
        self.pending_items = ctx.get_list_state(
            ListStateDescriptor("pending_items", Types.STRING())
        )

    def _enrich_and_emit(self, payload: str) -> Iterator[str]:
        """Enrich item payload with current order state (or defaults if absent)."""
        item = json.loads(payload)
        order_raw = self.order_state.value()

        if order_raw and not order_raw.startswith(self._CLEANUP_MARKER):
            order = json.loads(order_raw)
            item.update({
                "store_id":     order.get("store_id", 0),
                "customer_id":  order.get("customer_id", 0),
                "channel":      order.get("channel", "in_store"),
                "order_status": order.get("status", "confirmed"),
            })
        else:
            item.update({
                "store_id": 0, "customer_id": 0,
                "channel": "unknown", "order_status": "unknown",
            })
            log.warning(
                f"Order metadata missing for order_id={item.get('order_id')} "
                f"on item_id={item.get('item_id')} — 10s wait elapsed, emitting with defaults"
            )

        yield json.dumps(item)

    def process_element(self, value: str, ctx: KeyedProcessFunction.Context) -> Iterator[str]:
        tag, payload = value[0], value[2:]

        if tag == "O":
            self.order_state.update(payload)
            # Drain any items that arrived before this order event
            buffered = list(self.pending_items.get() or [])
            if buffered:
                self.pending_items.clear()
                for item_payload in buffered:
                    yield from self._enrich_and_emit(item_payload)
            # Register 1h cleanup timer to expire order state
            ctx.timer_service().register_processing_time_timer(
                int(datetime.now(timezone.utc).timestamp() * 1000) + 3_600_000
            )
            return

        # Item event — check if order state is ready
        order_raw = self.order_state.value()
        if order_raw and not order_raw.startswith(self._CLEANUP_MARKER):
            # Order state present — enrich immediately
            yield from self._enrich_and_emit(payload)
        else:
            # Order not yet arrived (replay ordering lag) — buffer and wait
            self.pending_items.add(payload)
            ctx.timer_service().register_processing_time_timer(
                int(datetime.now(timezone.utc).timestamp() * 1000) + self.RETRY_WAIT_MS
            )

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
        # Check for buffered items first — if any exist this is a retry timer.
        buffered = list(self.pending_items.get() or [])
        if buffered:
            self.pending_items.clear()
            for item_payload in buffered:
                yield from self._enrich_and_emit(item_payload)
            return
        # No pending items — this is a 1h cleanup timer. Expire order state.
        self.order_state.clear()


class StoreDimEnricher(KeyedProcessFunction):
    """
    Keyed by store_id. Same tag pattern as ProductDimEnricher.
      "S|{json}"  → store dim update
      "I|{json}"  → item with order metadata, needs store dim
    Emits fully enriched SaleEvent JSON.
    """

    def open(self, ctx: RuntimeContext):
        self.store_state = ctx.get_state(
            ValueStateDescriptor("store_dim", Types.STRING())
        )

    def process_element(self, value: str, ctx: KeyedProcessFunction.Context) -> Iterator[str]:
        tag, payload = value[0], value[2:]

        if tag == "S":
            self.store_state.update(payload)
            return

        item = json.loads(payload)
        store_raw = self.store_state.value()

        if store_raw:
            store = json.loads(store_raw)
            item.update({
                "store_name": store.get("store_name", ""),
                "region":     store.get("region", ""),
                "store_type": store.get("store_type", ""),
                "city":       store.get("city", ""),
                "state":      store.get("state", ""),
            })
        else:
            item.update({
                "store_name": f"Store-{item.get('store_id', 0)}",
                "region": "Unknown", "store_type": "unknown",
                "city": "", "state": "",
            })

        # Build final SaleEvent
        cdc_ts = item.get("cdc_ts_ms", 0)
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        event = {
            "event_id":       f"{item.get('order_id', 0)}_{item.get('item_id', 0)}",
            "order_id":       item.get("order_id", 0),
            "item_id":        item.get("item_id", 0),
            "store_id":       item.get("store_id", 0),
            "store_name":     item.get("store_name", ""),
            "region":         item.get("region", ""),
            "store_type":     item.get("store_type", ""),
            "customer_id":    item.get("customer_id", 0),
            "channel":        item.get("channel", "in_store"),
            "product_id":     item.get("product_id", 0),
            "sku":            item.get("sku", ""),
            "product_name":   item.get("product_name", ""),
            "category":       item.get("category", ""),
            "subcategory":    item.get("subcategory", ""),
            "brand":          item.get("brand", ""),
            "quantity":       item.get("quantity", 1),
            "unit_price":     item.get("unit_price", 0.0),
            "discount_pct":   item.get("discount_pct", 0.0),
            "line_total":     item.get("line_total", 0.0),
            "order_status":   item.get("order_status", "confirmed"),
            "event_time_ms":  cdc_ts if cdc_ts > 0 else now_ms,
            "event_time_iso": datetime.fromtimestamp(
                (cdc_ts if cdc_ts > 0 else now_ms) / 1000,
                tz=timezone.utc
            ).isoformat(),
            "processing_ts":  now_ms,
        }
        yield json.dumps(event)

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
        pass


# ─────────────────────────────────────────────────────────────
#  Table API Row converters (DataStream → Table)
# ─────────────────────────────────────────────────────────────

class ParseSaleEventRow(MapFunction):
    """
    Convert scored JSON string → typed Row for Table API sinks.
    Same pattern as ParseScoredJson in fraud-detection project.

    FIX: DataStream sinks added via .sink_to() are NOT included when
    t_env.execute_sql("INSERT INTO ...") triggers execution.
    All sinks must go through StatementSet — this converter bridges
    DataStream → Table so all outputs can be handled uniformly via SQL.
    """

    def map(self, value: str) -> Row:
        import json as _json
        d = _json.loads(value)
        return Row(
            event_id       = str(d.get("event_id", "")),
            order_id       = int(d.get("order_id", 0)),
            item_id        = int(d.get("item_id", 0)),
            store_id       = int(d.get("store_id", 0)),
            store_name     = str(d.get("store_name", "")),
            region         = str(d.get("region", "")),
            store_type     = str(d.get("store_type", "")),
            customer_id    = int(d.get("customer_id", 0)),
            channel        = str(d.get("channel", "")),
            product_id     = int(d.get("product_id", 0)),
            sku            = str(d.get("sku", "")),
            product_name   = str(d.get("product_name", "")),
            category       = str(d.get("category", "")),
            subcategory    = str(d.get("subcategory", "")),
            brand          = str(d.get("brand", "")),
            quantity       = int(d.get("quantity", 1)),
            unit_price     = float(d.get("unit_price", 0.0)),
            discount_pct   = float(d.get("discount_pct", 0.0)),
            line_total     = float(d.get("line_total", 0.0)),
            order_status   = str(d.get("order_status", "")),
            event_time_ms  = int(d.get("event_time_ms", 0)),
            event_time_iso = str(d.get("event_time_iso", "")),
            processing_ts  = int(d.get("processing_ts", 0)),
        )


class FilterActiveSales(FilterFunction):
    """Drop DELETE CDC events and orders with status 'cancelled' from silver layer."""

    def filter(self, value: str) -> bool:
        try:
            d = json.loads(value)
            if d.get("cdc_op") == CDCOp.DELETE:
                return False
            if d.get("order_status") == "cancelled":
                return False
            return True
        except Exception:
            return False