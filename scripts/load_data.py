import os
import hashlib
import random
from datetime import datetime, timedelta
import numpy as np
import pandas as pd
from faker import Faker
from sqlalchemy import create_engine
from dotenv import load_dotenv # 👈 Nouvel import


# Charge les variables depuis le fichier .env
load_dotenv()

# Remplace ton bloc de connexion par ceci :
DB_URI = "postgresql+psycopg://admin:admin@127.0.0.1:5433/churn"
ENGINE = create_engine(DB_URI)

fake = Faker()
rng = np.random.default_rng(42)
random.seed(42)

def fake_email_hash():
    return hashlib.sha256(fake.email().encode()).hexdigest()

def make_customers(n=5000):
    rows = []
    for i in range(1, n + 1):
        rows.append({
            "customer_id": i,
            "email_hash": fake_email_hash(),
            "tenure_months": random.randint(1, 36),
            "signup_date": datetime.now().date() - timedelta(days=random.randint(30, 1100)),
            "preferred_device": random.choice(["mobile", "desktop", "tablet"]),
            "satisfaction_score": round(random.uniform(1, 5), 2),
            "warehouse_to_home": random.randint(1, 20),
            "preferred_payment": random.choice(["card", "paypal", "transfer", "cod"]),
        })
    return pd.DataFrame(rows)

def make_orders(customers, avg_per_customer=100):
    rows, oid = [], 1
    now = datetime.now()
    for cid in customers["customer_id"]:
        n = max(1, int(random.gauss(avg_per_customer, 30)))
        for _ in range(n):
            rows.append({
                "order_id": oid,
                "customer_id": int(cid),
                "order_date": now - timedelta(days=random.randint(0, 730),
                                              hours=random.randint(0, 23)),
                "amount": round(random.uniform(5, 500), 2),
                "cashback": round(random.uniform(0, 50), 2),
                "n_items": random.randint(1, 10),
                "n_complaints": random.choice([0, 0, 0, 0, 1, 2]),
                "status": random.choice(["delivered", "delivered", "delivered",
                                         "cancelled", "returned"]),
            })
            oid += 1
    return pd.DataFrame(rows)

def make_labels(customers, orders):
    last_order = orders.groupby("customer_id")["order_date"].max()
    threshold = datetime.now() - timedelta(days=30)
    labels = []
    for cid in customers["customer_id"]:
        lo = last_order.get(cid)
        churn = 1 if (lo is None or lo < threshold) else 0
        labels.append({"customer_id": int(cid), "churn_30d": churn})
    return pd.DataFrame(labels)

def make_campaign_log(customers, labels, treatment_ratio=0.3):
    latent = rng.normal(0.08, 0.12, len(customers)).clip(0, 0.25)
    churn_dict = dict(zip(labels.customer_id, labels.churn_30d))
    rows = []
    for i, cid in enumerate(customers["customer_id"]):
        cid = int(cid)
        treated = 1 if random.random() < treatment_ratio else 0
        base_churn = churn_dict[cid]
        p_after = max(0.0, base_churn - (latent[i] if treated else 0.0))
        churn_after = 1 if random.random() < p_after else 0
        rows.append({
            "customer_id": cid,
            "sent_date": datetime.now() - timedelta(days=random.randint(40, 90)),
            "treatment": treated,
            "discount_pct": round(random.uniform(5, 30), 1) if treated else 0.0,
            "channel": random.choice(["email", "sms", "push"]) if treated else "none",
            "churn_30d_after": churn_after,
        })
    return pd.DataFrame(rows)

if __name__ == "__main__":
    print("-> Generating customers...");   customers = make_customers(5000)
    print("-> Generating orders...");      orders    = make_orders(customers)
    print("-> Generating churn labels..."); labels   = make_labels(customers, orders)
    print("-> Generating campaign_log (uplift)..."); campaigns = make_campaign_log(customers, labels)

    print(f"   customers    = {len(customers):,}")
    print(f"   orders       = {len(orders):,}")
    print(f"   campaigns    = {len(campaigns):,}")
    
    customers.to_sql("customers",    ENGINE, if_exists="append", index=False)
    orders.to_sql("orders",          ENGINE, if_exists="append", index=False)
    labels.to_sql("churn_labels",    ENGINE, if_exists="append", index=False)
    campaigns.to_sql("campaign_log", ENGINE, if_exists="append", index=False)
    print("[OK] Done.")