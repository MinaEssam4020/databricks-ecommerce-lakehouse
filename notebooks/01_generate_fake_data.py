# Databricks notebook source
# Databricks notebook source
# 01_generate_fake_data.py
# -----------------------------------------------------------------------------
# Generate deterministic fake e-commerce data across 4 batches and write the
# raw files into the Unity Catalog landing volume.
#
#   batch_001  initial full load            (operation = I)
#   batch_002  new activity + updates        (I / U)  + injected bad rows
#   batch_003  refunds, cancellations, dels  (I / U / D)
#   batch_004  late-arriving data            (earlier dates, arriving now)
#
# CDC entities (customers, products, orders): operation, updated_at, batch_id
# Append entities (order_items, payments, refunds, web_events): batch_id
# Deterministic: fixed seed -> identical data every run.
# -----------------------------------------------------------------------------

# COMMAND ----------





import os, csv, json, random
from datetime import date, datetime, timedelta

# ---- Configuration (edit here only) -----------------------------------------
CATALOG        = "ecommerce"
BRONZE_SCHEMA  = "ecommerce_bronze"
LANDING_VOLUME = "landing"
RAW_BASE_PATH  = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/{LANDING_VOLUME}/raw"

SEED = 42
random.seed(SEED)

N_CUSTOMERS_INIT = 1000
N_PRODUCTS       = 200
N_ORDERS_INIT    = 8000
N_ORDERS_B2      = 2000
N_ORDERS_B4_LATE = 60
WEB_EVENTS_INIT  = 30000
WEB_EVENTS_B2    = 12000
WEB_EVENTS_B3    = 8000
WEB_EVENTS_B4    = 2000

BATCH_DATES = {
    "batch_001": date(2026, 1, 1),
    "batch_002": date(2026, 1, 8),
    "batch_003": date(2026, 1, 15),
    "batch_004": date(2026, 1, 22),
}
LATE_ORDER_DATE   = date(2026, 1, 5)   # batch_004 late data uses these earlier dates
LATE_PAYMENT_DATE = date(2026, 1, 5)
LATE_REFUND_DATE  = date(2026, 1, 6)



# COMMAND ----------

# ---- Reference data ---------------------------------------------------------
COUNTRY_CITIES = {
    "Egypt": ["Cairo", "Giza", "Alexandria", "Mansoura"],
    "Saudi Arabia": ["Riyadh", "Jeddah", "Dammam"],
    "United Arab Emirates": ["Dubai", "Abu Dhabi", "Sharjah"],
    "Germany": ["Berlin", "Munich", "Hamburg"],
    "United Kingdom": ["London", "Manchester", "Birmingham"],
    "United States": ["New York", "Los Angeles", "Chicago"],
}
COUNTRIES   = list(COUNTRY_CITIES.keys())
CATEGORIES  = ["Electronics", "Fashion", "Home & Kitchen", "Beauty",
               "Sports", "Books", "Toys", "Automotive"]
BRANDS      = ["Acme", "Globex", "Umbrella", "Initech", "Soylent", "Hooli", "Stark", "Wayne"]
SEGMENTS    = ["regular", "VIP", "new"]
PAY_METHODS = ["card", "paypal", "cod", "bank_transfer", "applepay"]
REFUND_RSN  = ["defective", "wrong_item", "late_delivery", "changed_mind", "other"]
EVENT_TYPES = ["product_view", "add_to_cart", "checkout", "purchase"]
FIRST_NAMES = ["Mina", "Omar", "Sara", "Liam", "Noah", "Emma", "Ava", "Yara",
               "Hans", "Lena", "Ali", "Maya", "John", "Olivia", "Karim", "Nour"]
LAST_NAMES  = ["Hassan", "Smith", "Mueller", "Khan", "Ali", "Brown", "Wagner",
               "Said", "Jones", "Fischer", "Ahmed", "Davis", "Schmidt", "Nabil"]

def ts(d):  # date -> 'YYYY-MM-DD HH:MM:SS'
    return datetime(d.year, d.month, d.day, random.randint(8, 20),
                    random.randint(0, 59), random.randint(0, 59)).strftime("%Y-%m-%d %H:%M:%S")

def make_email(fn, ln, cid):
    return f"{fn.lower()}.{ln.lower()}{cid}@example.com"

# ---- File writers (one named file per entity inside the volume) -------------
def write_csv(batch_id, filename, rows, fieldnames):
    folder = f"{RAW_BASE_PATH}/{batch_id}"
    os.makedirs(folder, exist_ok=True)
    with open(f"{folder}/{filename}", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    print(f"  wrote {len(rows):>6} rows -> {batch_id}/{filename}")

def write_json(batch_id, filename, records):
    folder = f"{RAW_BASE_PATH}/{batch_id}"
    os.makedirs(folder, exist_ok=True)
    with open(f"{folder}/{filename}", "w") as f:
        for r in records:                       # newline-delimited JSON
            f.write(json.dumps(r) + "\n")
    print(f"  wrote {len(records):>6} rows -> {batch_id}/{filename}")


# COMMAND ----------

# ---- In-memory registries (so updates reference real rows) ------------------
customers, products, orders = {}, {}, {}
payments_idx = {}    # order_id -> successful payment_id (to link refunds)
order_amount = {}    # order_id -> total order value (for payments / refunds)
_next = {"order_item": 1, "payment": 1, "refund": 1, "event": 1}

def next_id(kind):
    v = _next[kind]; _next[kind] += 1; return v

CUST_FIELDS  = ["customer_id","first_name","last_name","email","country","city",
                "signup_date","customer_segment","updated_at","operation","batch_id"]
PROD_FIELDS  = ["product_id","product_name","category","brand","price","cost",
                "updated_at","operation","batch_id"]
ORDER_FIELDS = ["order_id","customer_id","order_date","order_status",
                "shipping_country","shipping_city","updated_at","operation","batch_id"]
OITEM_FIELDS = ["order_item_id","order_id","product_id","quantity","unit_price","batch_id"]
PAY_FIELDS   = ["payment_id","order_id","payment_method","payment_status",
                "payment_amount","payment_date","batch_id"]
REFUND_FIELDS= ["refund_id","order_id","payment_id","refund_amount",
                "refund_reason","refund_date","batch_id"]

# COMMAND ----------

# ---- Generators -------------------------------------------------------------
def gen_initial_customers(b, d):
    rows = []
    for cid in range(1, N_CUSTOMERS_INIT + 1):
        fn, ln = random.choice(FIRST_NAMES), random.choice(LAST_NAMES)
        country = random.choice(COUNTRIES); city = random.choice(COUNTRY_CITIES[country])
        rec = {"customer_id": cid, "first_name": fn, "last_name": ln,
               "email": make_email(fn, ln, cid), "country": country, "city": city,
               "signup_date": (d - timedelta(days=random.randint(0, 365))).isoformat(),
               "customer_segment": random.choice(SEGMENTS)}
        customers[cid] = rec
        rows.append({**rec, "updated_at": ts(d), "operation": "I", "batch_id": b})
    return rows

def gen_customer_updates(b, d, n_updates, n_new, start_new_id):
    rows = []
    for cid in random.sample(list(customers.keys()), n_updates):     # change a tracked attr
        rec = dict(customers[cid])
        change = random.choice(["segment", "city", "email"])
        if change == "segment":
            rec["customer_segment"] = random.choice([s for s in SEGMENTS if s != rec["customer_segment"]])
        elif change == "city":
            rec["country"] = random.choice(COUNTRIES)
            rec["city"] = random.choice(COUNTRY_CITIES[rec["country"]])
        else:
            rec["email"] = f"updated.{rec['first_name'].lower()}{cid}@example.com"
        customers[cid] = rec
        rows.append({**rec, "updated_at": ts(d), "operation": "U", "batch_id": b})
    for i in range(n_new):                                           # brand-new customers
        cid = start_new_id + i
        fn, ln = random.choice(FIRST_NAMES), random.choice(LAST_NAMES)
        country = random.choice(COUNTRIES); city = random.choice(COUNTRY_CITIES[country])
        rec = {"customer_id": cid, "first_name": fn, "last_name": ln,
               "email": make_email(fn, ln, cid), "country": country, "city": city,
               "signup_date": d.isoformat(), "customer_segment": "new"}
        customers[cid] = rec
        rows.append({**rec, "updated_at": ts(d), "operation": "I", "batch_id": b})
    return rows

def gen_initial_products(b, d):
    rows = []
    for pid in range(1, N_PRODUCTS + 1):
        cat = random.choice(CATEGORIES); price = round(random.uniform(5, 500), 2)
        rec = {"product_id": pid, "product_name": f"{cat} Item {pid}", "category": cat,
               "brand": random.choice(BRANDS), "price": price,
               "cost": round(price * random.uniform(0.4, 0.8), 2)}
        products[pid] = rec
        rows.append({**rec, "updated_at": ts(d), "operation": "I", "batch_id": b})
    return rows

def gen_product_updates(b, d, n_updates):
    rows = []
    for pid in random.sample(list(products.keys()), n_updates):
        rec = dict(products[pid]); rec["price"] = round(rec["price"] * random.uniform(0.8, 1.3), 2)
        products[pid] = rec
        rows.append({**rec, "updated_at": ts(d), "operation": "U", "batch_id": b})
    return rows

def gen_orders(b, d, n_orders, start_id, order_date=None):
    rows = []
    for i in range(n_orders):
        oid = start_id + i; cid = random.choice(list(customers.keys()))
        od = (order_date or d).isoformat()
        rec = {"order_id": oid, "customer_id": cid, "order_date": od, "order_status": "created",
               "shipping_country": customers[cid]["country"], "shipping_city": customers[cid]["city"]}
        orders[oid] = rec
        rows.append({**rec, "updated_at": ts(d), "operation": "I", "batch_id": b})
    return rows

def gen_order_updates(b, d, transitions):     # transitions: [(count, new_status, op), ...]
    rows = []
    pool = [oid for oid, r in orders.items() if r["order_status"] in ("created", "paid", "shipped")]
    random.shuffle(pool); idx = 0
    for count, new_status, op in transitions:
        for _ in range(count):
            if idx >= len(pool): break
            oid = pool[idx]; idx += 1
            rec = dict(orders[oid]); rec["order_status"] = new_status
            if op == "D": orders.pop(oid, None)
            else: orders[oid] = rec
            rows.append({**rec, "updated_at": ts(d), "operation": op, "batch_id": b})
    return rows

def inject_bad_orders(rows, b, d):
    cid = random.choice(list(customers.keys()))
    rows.append({"order_id": 990001, "customer_id": "", "order_date": d.isoformat(),       # missing customer_id
                 "order_status": "created", "shipping_country": "Egypt", "shipping_city": "Cairo",
                 "updated_at": ts(d), "operation": "I", "batch_id": b})
    rows.append({"order_id": 990002, "customer_id": cid, "order_date": d.isoformat(),       # invalid status
                 "order_status": "teleported", "shipping_country": "Germany", "shipping_city": "Berlin",
                 "updated_at": ts(d), "operation": "I", "batch_id": b})
    dup = {"order_id": 990003, "customer_id": cid, "order_date": d.isoformat(),             # duplicate order_id
           "order_status": "created", "shipping_country": "United States", "shipping_city": "Chicago",
           "updated_at": ts(d), "operation": "I", "batch_id": b}
    rows.append(dup); rows.append(dict(dup))
    return rows

def gen_order_items(b, order_ids, inject_bad=False):
    rows = []
    for oid in order_ids:
        for _ in range(random.randint(1, 3)):
            pid = random.choice(list(products.keys())); qty = random.randint(1, 5)
            order_amount[oid] = round(order_amount.get(oid, 0) + qty * products[pid]["price"], 2)
            rows.append({"order_item_id": next_id("order_item"), "order_id": oid, "product_id": pid,
                         "quantity": qty, "unit_price": products[pid]["price"], "batch_id": b})
    if inject_bad and rows: rows[0]["quantity"] = 0                  # BAD: quantity = 0
    return rows

def gen_payments(b, d, order_ids, fail_rate=0.1, inject_bad=False, payment_date=None):
    rows = []
    for oid in order_ids:
        status = "failed" if random.random() < fail_rate else random.choice(["success","success","success","pending"])
        amount = order_amount.get(oid, round(random.uniform(10, 500), 2)); pid = next_id("payment")
        if status == "success": payments_idx[oid] = pid
        rows.append({"payment_id": pid, "order_id": oid, "payment_method": random.choice(PAY_METHODS),
                     "payment_status": status, "payment_amount": amount,
                     "payment_date": (payment_date or d).isoformat(), "batch_id": b})
    if inject_bad and rows: rows[0]["payment_amount"] = -abs(rows[0]["payment_amount"])    # BAD: negative
    return rows

def gen_refunds(b, d, order_ids, inject_bad=False, refund_date=None):
    rows = []
    for oid in order_ids:
        base = order_amount.get(oid, round(random.uniform(10, 200), 2))
        rows.append({"refund_id": next_id("refund"), "order_id": oid,
                     "payment_id": payments_idx.get(oid, ""), "refund_amount": round(base * random.uniform(0.3, 1.0), 2),
                     "refund_reason": random.choice(REFUND_RSN),
                     "refund_date": (refund_date or d).isoformat(), "batch_id": b})
    if inject_bad and rows:                                          # BAD: refund > payment
        rows[0]["refund_amount"] = round(order_amount.get(rows[0]["order_id"], 100) * 5, 2)
    return rows

def gen_web_events(b, d, n_events, inject_bad=False):
    recs = []
    for _ in range(n_events):
        et = random.choices(EVENT_TYPES, weights=[60, 25, 10, 5])[0]    # funnel-shaped
        recs.append({"event_id": next_id("event"),
                     "customer_id": random.choice(list(customers.keys())) if random.random() < 0.7 else None,
                     "product_id": random.choice(list(products.keys())) if et != "checkout" else None,
                     "session_id": f"s{random.randint(1, 99999)}", "event_type": et,
                     "event_timestamp": ts(d), "batch_id": b})
    if inject_bad and recs: recs[0]["event_type"] = None             # BAD: missing event_type
    return recs


# COMMAND ----------

# ---- Build the four batches -------------------------------------------------
def build_batch_001():
    b = "batch_001"; d = BATCH_DATES[b]; print(f"\n=== {b} (initial full load) ===")
    write_csv(b, "customers.csv", gen_initial_customers(b, d), CUST_FIELDS)
    write_csv(b, "products.csv",  gen_initial_products(b, d),  PROD_FIELDS)
    order_rows = gen_orders(b, d, N_ORDERS_INIT, start_id=100001)
    ids = [r["order_id"] for r in order_rows]
    write_csv(b, "orders.csv", order_rows, ORDER_FIELDS)
    write_csv(b, "order_items.csv", gen_order_items(b, ids), OITEM_FIELDS)
    write_csv(b, "payments.csv", gen_payments(b, d, ids, fail_rate=0.05), PAY_FIELDS)
    write_csv(b, "refunds.csv", gen_refunds(b, d, random.sample(ids, 100)), REFUND_FIELDS)
    write_json(b, "web_events.json", gen_web_events(b, d, WEB_EVENTS_INIT))

def build_batch_002():
    b = "batch_002"; d = BATCH_DATES[b]; print(f"\n=== {b} (new activity + updates) ===")
    write_csv(b, "customers_cdc.csv", gen_customer_updates(b, d, 60, 100, 2001), CUST_FIELDS)
    prod_rows = gen_product_updates(b, d, 30)
    prod_rows.append({"product_id": 1, "product_name": "Electronics Item 1", "category": "Electronics",
                      "brand": "Acme", "price": -19.99, "cost": 10.0,            # BAD: negative price
                      "updated_at": ts(d), "operation": "U", "batch_id": b})
    write_csv(b, "products_cdc.csv", prod_rows, PROD_FIELDS)
    new_orders = gen_orders(b, d, N_ORDERS_B2, start_id=200001)
    new_ids = [r["order_id"] for r in new_orders]
    order_rows = new_orders + gen_order_updates(b, d, [(800, "paid", "U"), (400, "shipped", "U")])
    inject_bad_orders(order_rows, b, d)
    write_csv(b, "orders_cdc.csv", order_rows, ORDER_FIELDS)
    write_csv(b, "order_items.csv", gen_order_items(b, new_ids, inject_bad=True), OITEM_FIELDS)
    write_csv(b, "payments.csv", gen_payments(b, d, new_ids, fail_rate=0.15, inject_bad=True), PAY_FIELDS)
    write_csv(b, "refunds.csv", [], REFUND_FIELDS)
    write_json(b, "web_events.json", gen_web_events(b, d, WEB_EVENTS_B2, inject_bad=True))

def build_batch_003():
    b = "batch_003"; d = BATCH_DATES[b]; print(f"\n=== {b} (refunds, cancellations, deletes) ===")
    write_csv(b, "customers_cdc.csv", gen_customer_updates(b, d, 50, 40, 3001), CUST_FIELDS)
    write_csv(b, "products_cdc.csv", gen_product_updates(b, d, 20), PROD_FIELDS)
    upd = gen_order_updates(b, d, [(200, "cancelled", "U"), (400, "returned", "U"), (15, "cancelled", "D")])
    write_csv(b, "orders_cdc.csv", upd, ORDER_FIELDS)
    returned_ids = [r["order_id"] for r in upd if r["order_status"] == "returned"]
    write_csv(b, "order_items.csv", [], OITEM_FIELDS)
    write_csv(b, "payments.csv", [], PAY_FIELDS)
    write_csv(b, "refunds.csv", gen_refunds(b, d, returned_ids, inject_bad=True), REFUND_FIELDS)
    write_json(b, "web_events.json", gen_web_events(b, d, WEB_EVENTS_B3))

def build_batch_004():
    b = "batch_004"; d = BATCH_DATES[b]; print(f"\n=== {b} (late-arriving data) ===")
    late_orders = gen_orders(b, d, N_ORDERS_B4_LATE, start_id=400001, order_date=LATE_ORDER_DATE)
    late_ids = [r["order_id"] for r in late_orders]
    write_csv(b, "customers_cdc.csv", [], CUST_FIELDS)
    write_csv(b, "products_cdc.csv", [], PROD_FIELDS)
    write_csv(b, "orders_cdc.csv", late_orders, ORDER_FIELDS)
    write_csv(b, "order_items.csv", gen_order_items(b, late_ids), OITEM_FIELDS)
    write_csv(b, "payments.csv", gen_payments(b, d, late_ids, fail_rate=0.05, payment_date=LATE_PAYMENT_DATE), PAY_FIELDS)
    old_ids = random.sample([oid for oid in order_amount if oid < 200001], 50)   # late refunds for OLD orders
    write_csv(b, "refunds.csv", gen_refunds(b, d, old_ids, refund_date=LATE_REFUND_DATE), REFUND_FIELDS)
    write_json(b, "web_events.json", gen_web_events(b, d, WEB_EVENTS_B4))

build_batch_001(); build_batch_002(); build_batch_003(); build_batch_004()
print("\nAll batches generated.")

# COMMAND ----------

# ---- Verify files on disk ---------------------------------------------------
for b in ["batch_001", "batch_002", "batch_003", "batch_004"]:
    print(f"\n{b}:")
    for f in sorted(os.listdir(f"{RAW_BASE_PATH}/{b}")):
        print(f"  {f:<20} {os.path.getsize(f'{RAW_BASE_PATH}/{b}/{f}'):>10,} bytes")

# COMMAND ----------

# ---- Quick peek (sanity check the shapes + CDC ops + bad rows) --------------
print("customers (batch_001):")
display(spark.read.csv(f"{RAW_BASE_PATH}/batch_001/customers.csv", header=True).limit(5))
print("orders_cdc (batch_002) — look for I/U + the 99000x bad rows:")
display(spark.read.csv(f"{RAW_BASE_PATH}/batch_002/orders_cdc.csv", header=True)
        .orderBy("order_id", ascending=False).limit(8))
print("web_events (batch_001):")
display(spark.read.json(f"{RAW_BASE_PATH}/batch_001/web_events.json").limit(5))