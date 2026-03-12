"""
Data models for the retail analytics pipeline.
Covers: CDC event envelope, domain events, aggregation results.
"""

from dataclasses import dataclass, asdict, field
from typing import Optional, List, Dict, Any
from enum import Enum
import json


# ─────────────────────────────────────────────────────────────
#  CDC operation types (Debezium standard)
# ─────────────────────────────────────────────────────────────

class CDCOp(str, Enum):
    CREATE  = "c"   # INSERT
    UPDATE  = "u"   # UPDATE
    DELETE  = "d"   # DELETE
    READ    = "r"   # Initial snapshot read
    TRUNCATE = "t"  # TRUNCATE (not supported by all connectors)


# ─────────────────────────────────────────────────────────────
#  Raw Debezium CDC envelope
#  Debezium emits: {"before": {...}, "after": {...}, "op": "c/u/d/r", "ts_ms": ...}
# ─────────────────────────────────────────────────────────────

@dataclass
class CDCEnvelope:
    op:          str            # c/u/d/r
    ts_ms:       int            # event timestamp from Debezium
    before:      Optional[dict] # row state before change (None for INSERT)
    after:       Optional[dict] # row state after change (None for DELETE)
    source_table: str           # e.g. "orders", "order_items"
    transaction_id: Optional[str] = None

    @classmethod
    def from_json(cls, raw: str, source_table: str) -> "CDCEnvelope":
        d = json.loads(raw)
        # Debezium wraps payload in "payload" key when schemas are enabled
        payload = d.get("payload", d)
        return cls(
            op           = payload.get("op", "r"),
            ts_ms        = payload.get("ts_ms", 0),
            before       = payload.get("before"),
            after        = payload.get("after"),
            source_table = source_table,
            transaction_id = payload.get("transaction", {}).get("id")
                             if payload.get("transaction") else None,
        )

    def row(self) -> Optional[dict]:
        """Return the relevant row: 'after' for c/u/r, 'before' for d."""
        if self.op == CDCOp.DELETE:
            return self.before
        return self.after

    def is_delete(self) -> bool:
        return self.op == CDCOp.DELETE


# ─────────────────────────────────────────────────────────────
#  Domain models
# ─────────────────────────────────────────────────────────────

@dataclass
class Order:
    order_id:        int
    customer_id:     int
    store_id:        int
    status:          str
    channel:         str
    total_amount:    float
    discount_amount: float
    tax_amount:      float
    created_at:      str
    updated_at:      str
    # CDC metadata
    cdc_op:          str    = "c"
    cdc_ts_ms:       int    = 0

    @classmethod
    def from_cdc(cls, envelope: CDCEnvelope) -> Optional["Order"]:
        row = envelope.row()
        if row is None:
            return None
        return cls(
            order_id        = row["order_id"],
            customer_id     = row.get("customer_id") or 0,
            store_id        = row.get("store_id") or 0,
            status          = row.get("status", "pending"),
            channel         = row.get("channel", "in_store"),
            total_amount    = float(row.get("total_amount") or 0),
            discount_amount = float(row.get("discount_amount") or 0),
            tax_amount      = float(row.get("tax_amount") or 0),
            created_at      = row.get("created_at", ""),
            updated_at      = row.get("updated_at", ""),
            cdc_op          = envelope.op,
            cdc_ts_ms       = envelope.ts_ms,
        )


@dataclass
class OrderItem:
    item_id:     int
    order_id:    int
    product_id:  int
    quantity:    int
    unit_price:  float
    discount_pct: float
    line_total:  float
    created_at:  str
    cdc_op:      str = "c"
    cdc_ts_ms:   int = 0

    @classmethod
    def from_cdc(cls, envelope: CDCEnvelope) -> Optional["OrderItem"]:
        row = envelope.row()
        if row is None:
            return None
        qty        = int(row.get("quantity", 1))
        unit_price = float(row.get("unit_price", 0))
        disc       = float(row.get("discount_pct", 0))
        return cls(
            item_id      = row["item_id"],
            order_id     = row.get("order_id", 0),
            product_id   = row.get("product_id", 0),
            quantity     = qty,
            unit_price   = unit_price,
            discount_pct = disc,
            line_total   = float(row.get("line_total") or
                                 qty * unit_price * (1 - disc / 100)),
            created_at   = row.get("created_at", ""),
            cdc_op       = envelope.op,
            cdc_ts_ms    = envelope.ts_ms,
        )


@dataclass
class Product:
    product_id:   int
    sku:          str
    product_name: str
    category:     str
    subcategory:  str
    brand:        str
    unit_cost:    float
    unit_price:   float
    is_active:    bool

    @classmethod
    def from_cdc(cls, envelope: CDCEnvelope) -> Optional["Product"]:
        row = envelope.row()
        if row is None:
            return None
        return cls(
            product_id   = row["product_id"],
            sku          = row.get("sku", ""),
            product_name = row.get("product_name", ""),
            category     = row.get("category", ""),
            subcategory  = row.get("subcategory", ""),
            brand        = row.get("brand", ""),
            unit_cost    = float(row.get("unit_cost") or 0),
            unit_price   = float(row.get("unit_price") or 0),
            is_active    = bool(row.get("is_active", True)),
        )


@dataclass
class Store:
    store_id:   int
    store_name: str
    city:       str
    state:      str
    country:    str
    region:     str
    store_type: str

    @classmethod
    def from_cdc(cls, envelope: CDCEnvelope) -> Optional["Store"]:
        row = envelope.row()
        if row is None:
            return None
        return cls(
            store_id   = row["store_id"],
            store_name = row.get("store_name", ""),
            city       = row.get("city", ""),
            state      = row.get("state", ""),
            country    = row.get("country", "US"),
            region     = row.get("region", ""),
            store_type = row.get("store_type", ""),
        )


# ─────────────────────────────────────────────────────────────
#  Enriched sale event (output of Flink silver layer)
# ─────────────────────────────────────────────────────────────

@dataclass
class SaleEvent:
    """A fully enriched sale event joining order_items + orders + products + stores."""
    event_id:        str
    order_id:        int
    item_id:         int
    store_id:        int
    store_name:      str
    region:          str
    store_type:      str
    customer_id:     int
    channel:         str
    product_id:      int
    sku:             str
    product_name:    str
    category:        str
    subcategory:     str
    brand:           str
    quantity:        int
    unit_price:      float
    discount_pct:    float
    line_total:      float
    order_status:    str
    event_time_ms:   int    # epoch ms for Flink event-time
    event_time_iso:  str
    processing_ts:   int

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())


# ─────────────────────────────────────────────────────────────
#  Window aggregation results
# ─────────────────────────────────────────────────────────────

@dataclass
class SalesAggregate1Min:
    """1-minute tumbling window aggregate per store+category."""
    window_start:    str    # ISO8601
    window_end:      str
    store_id:        int
    store_name:      str
    region:          str
    category:        str
    total_revenue:   float
    total_quantity:  int
    order_count:     int
    avg_order_value: float

    def to_json(self) -> str:
        return json.dumps(asdict(self))


@dataclass
class StoreMetric:
    """Hourly store-level KPI aggregate."""
    metric_ts:       str
    store_id:        int
    store_name:      str
    region:          str
    store_type:      str
    hourly_revenue:  float
    hourly_orders:   int
    hourly_items:    int
    top_category:    str
    avg_basket_size: float

    def to_json(self) -> str:
        return json.dumps(asdict(self))
