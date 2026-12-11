"""
AtlasShop OLTP workload generator.

Two modes:
  backfill : bulk-insert historical orders spread over the last N months
             (gives dbt something to analyse "over different periods of time")
  stream   : continuous mix of INSERT / UPDATE / DELETE at a target rate
             (this is what Debezium captures and streams to Kafka)

Configuration is via environment variables (see .env) or CLI flags.
"""
import argparse
import logging
import os
import random
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import psycopg2
from faker import Faker

log = logging.getLogger("generator")
fake = Faker(["fr_FR", "en_US"])

# Moroccan cities -> administrative region (used later for Gold partitioning by region)
CITIES = {
    "Casablanca": "Casablanca-Settat", "Settat": "Casablanca-Settat", "El Jadida": "Casablanca-Settat",
    "Rabat": "Rabat-Sale-Kenitra", "Sale": "Rabat-Sale-Kenitra", "Kenitra": "Rabat-Sale-Kenitra",
    "Fes": "Fes-Meknes", "Meknes": "Fes-Meknes", "Ifrane": "Fes-Meknes",
    "Marrakech": "Marrakech-Safi", "Safi": "Marrakech-Safi", "Essaouira": "Marrakech-Safi",
    "Tangier": "Tanger-Tetouan-Al Hoceima", "Tetouan": "Tanger-Tetouan-Al Hoceima",
    "Agadir": "Souss-Massa", "Taroudant": "Souss-Massa",
    "Oujda": "Oriental", "Nador": "Oriental",
}
CITY_WEIGHTS = [20, 3, 3, 10, 5, 4, 8, 5, 2, 10, 2, 3, 8, 4, 6, 2, 3, 2]
CHANNELS, CHANNEL_W = ["web", "mobile", "store"], [45, 45, 10]
METHODS, METHOD_W = ["card", "cash_on_delivery", "wallet", "bank_transfer"], [40, 40, 15, 5]
NEXT_STATUS = {"pending": "paid", "paid": "shipped", "shipped": "delivered"}

# Weighted action mix for stream mode (sums to 100)
ACTIONS = {
    "new_order": 45,
    "advance_order": 30,
    "new_customer": 8,
    "update_customer": 5,
    "update_product": 7,
    "cancel_order": 4,
    "delete_order": 1,   # hard DELETE -> exercises Debezium tombstones / op='d'
}


def connect(args):
    return psycopg2.connect(
        host=args.host, port=args.port, dbname=args.db,
        user=args.user, password=args.password,
        options="-c search_path=shop,public",
        # PGHOST may list several nodes ("pg-primary,pg-replica1,pg-replica2").
        # libpq tries them in order and keeps the one that accepts writes,
        # so after a failover the generator reconnects to the promoted replica.
        target_session_attrs="read-write",
        connect_timeout=3,
    )


# ---------------------------------------------------------------- actions
def new_customer(cur, created_at=None):
    city = random.choices(list(CITIES), weights=CITY_WEIGHTS)[0]
    segment = random.choices(["regular", "premium", "vip"], weights=[80, 15, 5])[0]
    # 48-bit random suffix (seedable) -> practically unique even for millions of customers (UNIQUE constraint on email)
    email = f"{fake.user_name()}.{random.getrandbits(48):012x}@{fake.free_email_domain()}"
    cur.execute(
        """INSERT INTO customers (first_name, last_name, email, city, region, segment, created_at)
           VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING customer_id""",
        (fake.first_name(), fake.last_name(), email, city, CITIES[city], segment,
         created_at or datetime.now(timezone.utc)),
    )
    return cur.fetchone()[0]


def random_customer(cur):
    # Index-based random pick: O(log n) instead of ORDER BY random() (full scan + sort)
    cur.execute(
        """SELECT customer_id FROM customers
           WHERE customer_id >= (SELECT floor(random() * max(customer_id))::bigint + 1 FROM customers)
           ORDER BY customer_id LIMIT 1"""
    )
    row = cur.fetchone()
    return row[0] if row else new_customer(cur)


def new_order(cur, products, order_ts=None, final_status=None):
    order_ts = order_ts or datetime.now(timezone.utc)
    customer_id = random_customer(cur)
    channel = random.choices(CHANNELS, weights=CHANNEL_W)[0]
    cur.execute(
        """INSERT INTO orders (customer_id, order_ts, status, channel)
           VALUES (%s,%s,'pending',%s) RETURNING order_id""",
        (customer_id, order_ts, channel),
    )
    order_id = cur.fetchone()[0]

    total = Decimal("0")
    for product_id, price in random.sample(products, k=random.randint(1, 4)):
        qty = random.choices([1, 2, 3, 5], weights=[70, 20, 8, 2])[0]
        total += price * qty
        cur.execute(
            """INSERT INTO order_items (order_id, order_ts, product_id, quantity, unit_price)
               VALUES (%s,%s,%s,%s,%s)""",
            (order_id, order_ts, product_id, qty, price),
        )
    status = final_status or "pending"
    cur.execute("UPDATE orders SET total_amount=%s, status=%s WHERE order_id=%s AND order_ts=%s",
                (total, status, order_id, order_ts))
    if status != "pending" and status != "cancelled":
        method = random.choices(METHODS, weights=METHOD_W)[0]
        cur.execute(
            """INSERT INTO payments (order_id, order_ts, method, amount, status, paid_at)
               VALUES (%s,%s,%s,%s,'captured',%s)""",
            (order_id, order_ts, method, total, order_ts + timedelta(minutes=random.randint(1, 90))),
        )
    return order_id


def pick_open_order(cur, statuses):
    # Only look at the recent partitions -> partition pruning keeps this cheap
    cur.execute(
        """SELECT order_id, order_ts, status, total_amount FROM orders
           WHERE status = ANY(%s) AND order_ts > now() - interval '7 days'
           ORDER BY random() LIMIT 1""",
        (list(statuses),),
    )
    return cur.fetchone()


def advance_order(cur, _products):
    row = pick_open_order(cur, NEXT_STATUS.keys())
    if not row:
        return
    order_id, order_ts, status, total = row
    nxt = NEXT_STATUS[status]
    cur.execute("UPDATE orders SET status=%s WHERE order_id=%s AND order_ts=%s", (nxt, order_id, order_ts))
    if nxt == "paid":
        cur.execute(
            """INSERT INTO payments (order_id, order_ts, method, amount, status)
               VALUES (%s,%s,%s,%s,'captured')""",
            (order_id, order_ts, random.choices(METHODS, weights=METHOD_W)[0], total),
        )


def cancel_order(cur, _products):
    row = pick_open_order(cur, ["pending", "paid"])
    if not row:
        return
    order_id, order_ts, status, _ = row
    cur.execute("UPDATE orders SET status='cancelled' WHERE order_id=%s AND order_ts=%s", (order_id, order_ts))
    if status == "paid":
        cur.execute("UPDATE payments SET status='refunded' WHERE order_id=%s AND order_ts=%s",
                    (order_id, order_ts))


def delete_order(cur, _products):
    row = pick_open_order(cur, ["cancelled", "pending"])
    if row:  # ON DELETE CASCADE removes items + payments -> several DELETE events
        cur.execute("DELETE FROM orders WHERE order_id=%s AND order_ts=%s", (row[0], row[1]))


def update_customer(cur, _products):
    cid = random_customer(cur)
    if random.random() < 0.5:
        city = random.choices(list(CITIES), weights=CITY_WEIGHTS)[0]
        cur.execute("UPDATE customers SET city=%s, region=%s WHERE customer_id=%s",
                    (city, CITIES[city], cid))
    else:
        cur.execute("UPDATE customers SET segment=%s WHERE customer_id=%s",
                    (random.choice(["regular", "premium", "vip"]), cid))


def update_product(cur, products):
    product_id, price = random.choice(products)
    if random.random() < 0.3:  # price change (+/- 10%)
        new_price = (price * Decimal(str(round(random.uniform(0.9, 1.1), 2)))).quantize(Decimal("0.01"))
        cur.execute("UPDATE products SET price=%s WHERE product_id=%s", (new_price, product_id))
    else:  # restock
        cur.execute("UPDATE products SET stock = stock + %s WHERE product_id=%s",
                    (random.randint(10, 100), product_id))


def load_products(cur):
    cur.execute("SELECT product_id, price FROM products")
    return cur.fetchall()


# ---------------------------------------------------------------- modes
def backfill(conn, months, orders_per_day, customers):
    with conn.cursor() as cur:
        products = load_products(cur)
        start = datetime.now(timezone.utc) - timedelta(days=30 * months)
        log.info("Backfill: %d customers, %d months, ~%d orders/day", customers, months, orders_per_day)
        for i in range(customers):
            new_customer(cur, created_at=start - timedelta(days=random.randint(0, 60)))
            if (i + 1) % 5000 == 0:
                conn.commit()
                log.info("  ... %d customers created", i + 1)
        conn.commit()

        day, total = start, 0
        while day < datetime.now(timezone.utc) - timedelta(days=1):
            # weekend + end-of-month seasonality so time-period analytics show patterns
            factor = 1.3 if day.weekday() >= 5 else 1.0
            factor *= 1.25 if day.day >= 25 else 1.0
            for _ in range(int(random.gauss(orders_per_day * factor, orders_per_day * 0.15))):
                ts = day.replace(hour=random.randint(0, 23), minute=random.randint(0, 59),
                                 second=random.randint(0, 59))
                status = random.choices(["delivered", "cancelled", "shipped"], weights=[85, 10, 5])[0]
                new_order(cur, products, order_ts=ts, final_status=status)
                total += 1
            conn.commit()
            if day.day == 1 or total % 20000 < orders_per_day:
                log.info("  ... %s reached, %d orders so far", day.date(), total)
            day += timedelta(days=1)
        log.info("Backfill done: %d historical orders", total)


def stream(conn, rate, duration):
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))

    actions = {name: globals()[name] for name in ACTIONS}
    names, weights = list(ACTIONS), list(ACTIONS.values())
    counts = dict.fromkeys(names, 0)
    t_end = time.time() + duration if duration > 0 else float("inf")

    with conn.cursor() as cur:
        products = load_products(cur)
        log.info("Streaming at ~%.1f tx/s (Ctrl+C to stop)", rate)
        n = 0
        while not stop["flag"] and time.time() < t_end:
            t0 = time.time()
            name = random.choices(names, weights=weights)[0]
            try:
                fn = actions[name]
                fn(cur) if name == "new_customer" else fn(cur, products)
                conn.commit()          # one action = one transaction = one CDC tx boundary
                counts[name] += 1
            except (psycopg2.OperationalError, psycopg2.InterfaceError):
                # connection lost (e.g. primary down) -> exit; Docker restarts us and
                # the multi-host connection string finds the new primary
                log.error("Lost connection to the database, exiting for restart")
                raise
            except psycopg2.Error as e:
                conn.rollback()
                log.warning("%s failed: %s", name, e.pgerror or e)
            n += 1
            if n % 200 == 0:
                log.info("tx=%d %s", n, counts)
                products = load_products(cur)  # pick up price changes
            time.sleep(max(0.0, 1.0 / rate - (time.time() - t0)))
    log.info("Stopped. Totals: %s", counts)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("mode", choices=["backfill", "stream", "both"])
    p.add_argument("--host", default=os.getenv("PGHOST", "localhost"))
    p.add_argument("--port", type=int, default=int(os.getenv("PGPORT", 5432)))
    p.add_argument("--db", default=os.getenv("PGDATABASE", "atlasshop"))
    p.add_argument("--user", default=os.getenv("PGUSER", "shop_app"))
    p.add_argument("--password", default=os.getenv("PGPASSWORD", "shop_app_pw"))
    p.add_argument("--months", type=int, default=int(os.getenv("GEN_BACKFILL_MONTHS", 6)))
    p.add_argument("--orders-per-day", type=int, default=int(os.getenv("GEN_ORDERS_PER_DAY", 150)))
    p.add_argument("--customers", type=int, default=int(os.getenv("GEN_CUSTOMERS", 2000)))
    p.add_argument("--rate", type=float, default=float(os.getenv("GEN_RATE", 5)))
    p.add_argument("--duration", type=int, default=int(os.getenv("GEN_DURATION", 0)),
                   help="seconds to stream, 0 = forever")
    p.add_argument("--seed", type=int, default=os.getenv("GEN_SEED"))
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.seed is not None:
        random.seed(int(args.seed))
        Faker.seed(int(args.seed))

    for attempt in range(30):  # wait for Postgres to be ready
        try:
            conn = connect(args)
            break
        except psycopg2.OperationalError:
            log.info("Waiting for Postgres at %s:%s ...", args.host, args.port)
            time.sleep(2)
    else:
        sys.exit("Postgres not reachable")

    if args.mode in ("backfill", "both"):
        backfill(conn, args.months, args.orders_per_day, args.customers)
    if args.mode in ("stream", "both"):
        stream(conn, args.rate, args.duration)
    conn.close()


if __name__ == "__main__":
    main()
