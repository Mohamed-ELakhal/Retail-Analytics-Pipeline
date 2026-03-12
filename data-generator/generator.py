"""
Retail Data Generator — simulates retail operations in Postgres.
Inserts orders + order_items, which Debezium captures via CDC.
"""
import argparse, logging, os, random, signal, time, threading
from typing import List, Optional
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")
log = logging.getLogger("retail.generator")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres.retail-analytics")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("POSTGRES_DB",       "retail_db")
PG_USER = os.getenv("POSTGRES_USER",     "retail_user")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "retail_pass")

CHANNELS        = ["in_store", "online", "mobile"]
CHANNEL_WEIGHTS = [50, 30, 20]

STATUS_FLOW = {
    "confirmed": ["shipped", "cancelled"],
    "shipped":   ["delivered"],
}


class GeneratorMetrics:
    def __init__(self):
        self.orders_created = 0; self.items_created = 0
        self.status_updates = 0; self.errors = 0
        self._lock = threading.Lock()

    def add_order(self, items):
        with self._lock:
            self.orders_created += 1; self.items_created += items

    def add_update(self):
        with self._lock: self.status_updates += 1

    def add_error(self):
        with self._lock: self.errors += 1

    def summary(self):
        with self._lock:
            return (f"Orders={self.orders_created:,}  Items={self.items_created:,}  "
                    f"Updates={self.status_updates:,}  Errors={self.errors:,}")


def connect_with_retry(max_attempts=30, delay=5.0):
    for attempt in range(1, max_attempts + 1):
        try:
            conn = psycopg2.connect(host=PG_HOST, port=PG_PORT, dbname=PG_DB,
                user=PG_USER, password=PG_PASS, connect_timeout=10)
            conn.autocommit = False
            log.info(f"Connected to Postgres at {PG_HOST}:{PG_PORT}/{PG_DB}")
            return conn
        except psycopg2.OperationalError as e:
            if attempt == max_attempts: raise
            log.warning(f"Postgres not ready ({attempt}/{max_attempts}): {e}")
            time.sleep(delay)


def load_reference_data(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT store_id FROM stores")
        stores = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT store_id FROM stores WHERE store_type = 'online'")
        online = [r[0] for r in cur.fetchall()] or stores
        cur.execute("SELECT product_id, unit_price FROM products WHERE is_active = TRUE")
        products = [(r[0], float(r[1])) for r in cur.fetchall()]
        cur.execute("SELECT customer_id FROM customers")
        customers = [r[0] for r in cur.fetchall()]
    log.info(f"Loaded {len(stores)} stores, {len(products)} products, {len(customers)} customers")
    return {"stores": stores, "online": online, "products": products, "customers": customers}


class RetailOrderGenerator:
    def __init__(self, tps=5.0, flash_sale_every=500):
        self.tps = tps
        self.sleep_per_order = 1.0 / tps if tps > 0 else 0
        self.flash_sale_every = flash_sale_every
        self.metrics = GeneratorMetrics()
        self.running = True
        self._counter = 0
        self._pending: List[int] = []
        self._ref = None
        signal.signal(signal.SIGINT,  self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, signum, frame):
        log.info(f"Signal {signum} — shutting down...")
        self.running = False

    def _create_order(self, conn):
        ref = self._ref
        customer_id = random.choice(ref["customers"])
        channel = random.choices(CHANNELS, weights=CHANNEL_WEIGHTS)[0]
        store_id = random.choice(ref["online"] if channel == "online" else ref["stores"])
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO orders (customer_id, store_id, status, channel) "
                    "VALUES (%s, %s, 'confirmed', %s) RETURNING order_id",
                    (customer_id, store_id, channel))
                order_id = cur.fetchone()[0]
                n_items = random.choices([1,2,3,4,5], weights=[40,30,15,10,5])[0]
                chosen = random.sample(ref["products"], min(n_items, len(ref["products"])))
                items = [(order_id, pid, random.randint(1,3), price,
                          round(random.uniform(0,15) if channel=="online" else random.uniform(0,5), 1))
                         for pid, price in chosen]
                execute_values(cur,
                    "INSERT INTO order_items (order_id, product_id, quantity, unit_price, discount_pct) VALUES %s",
                    items)
                cur.execute(
                    "UPDATE orders SET total_amount=(SELECT SUM(line_total) FROM order_items WHERE order_id=%s),"
                    "updated_at=NOW() WHERE order_id=%s", (order_id, order_id))
            conn.commit()
            self.metrics.add_order(len(items))
            return order_id
        except Exception as e:
            conn.rollback(); self.metrics.add_error()
            log.error(f"Order creation failed: {e}")
            return None

    def _maybe_update_status(self, conn):
        if not self._pending: return
        for order_id in random.sample(self._pending, min(3, len(self._pending))):
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT status FROM orders WHERE order_id=%s", (order_id,))
                    row = cur.fetchone()
                    if not row: continue
                    nexts = STATUS_FLOW.get(row[0], [])
                    if not nexts: continue
                    new = random.choices(nexts, weights=[95,5] if len(nexts)==2 else [100])[0]
                    cur.execute("UPDATE orders SET status=%s, updated_at=NOW() WHERE order_id=%s",
                                (new, order_id))
                conn.commit(); self.metrics.add_update()
                if new in ("delivered", "cancelled"):
                    self._pending.remove(order_id)
            except Exception as e:
                conn.rollback(); log.warning(f"Status update error for {order_id}: {e}")

    def _flash_sale_burst(self, conn, n=30):
        log.warning(f"[FLASH SALE] Injecting {n} orders...")
        for _ in range(n):
            oid = self._create_order(conn)
            if oid: self._pending.append(oid)

    def _start_stats_printer(self):
        def _p():
            while self.running:
                time.sleep(15)
                log.info(f"[STATS] {self.metrics.summary()}")
        threading.Thread(target=_p, daemon=True).start()

    def run(self, conn):
        self._ref = load_reference_data(conn)
        self._start_stats_printer()
        log.info(f"Generating orders at {self.tps} TPS...")
        while self.running:
            t0 = time.monotonic()
            oid = self._create_order(conn)
            if oid:
                self._pending.append(oid)
                if len(self._pending) > 500:
                    self._pending = self._pending[-500:]
            self._counter += 1
            if self._counter % 10 == 0: self._maybe_update_status(conn)
            if self._counter % self.flash_sale_every == 0: self._flash_sale_burst(conn)
            sleep = self.sleep_per_order - (time.monotonic() - t0)
            if sleep > 0: time.sleep(sleep)
        log.info(f"Done. {self.metrics.summary()}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--tps", type=float, default=5.0)
    p.add_argument("--flash-every", type=int, default=500)
    args = p.parse_args()
    conn = connect_with_retry()
    RetailOrderGenerator(tps=args.tps, flash_sale_every=args.flash_every).run(conn)
    conn.close()

if __name__ == "__main__": main()
