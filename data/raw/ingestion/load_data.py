import pandas as pd
import psycopg2
from sqlalchemy import create_engine
import os

# ── DATABASE CONNECTION ───────────────────────────────────────────────────────
DB_CONFIG = {
    "host":     "localhost",
    "port":     5432,
    "database": "postgres",
    "user":     "postgres",
    "password": "postgres123"
}

DATA_DIR = r"C:\Users\Public\PycharmProjects\ecommerce_pipeline\data\raw"

def get_engine():
    url = f"postgresql://{DB_CONFIG['user']}:{DB_CONFIG['password']}@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"
    return create_engine(url)

# ── LOAD EACH CSV INTO POSTGRESQL ─────────────────────────────────────────────
def load_table(filename, table_name, engine):
    filepath = os.path.join(DATA_DIR, filename)
    print(f"Loading {filename}...")
    df = pd.read_csv(filepath)
    print(f"  Shape: {df.shape}")
    df.to_sql(
        table_name,
        engine,
        if_exists="replace",   # replace if table exists
        index=False,
        chunksize=1000         # load 1000 rows at a time
    )
    print(f"  Loaded {len(df)} rows into {table_name} ✅")
    return len(df)

def main():
    print("="*50)
    print("OLIST DATA INGESTION")
    print("="*50)

    engine = get_engine()

    # load all tables
    tables = [
        ("olist_orders_dataset.csv",        "olist_orders"),
        ("olist_order_items_dataset.csv",    "olist_order_items"),
        ("olist_customers_dataset.csv",      "olist_customers"),
        ("olist_products_dataset.csv",       "olist_products"),
        ("olist_sellers_dataset.csv",        "olist_sellers"),
        ("olist_order_payments_dataset.csv", "olist_payments"),
        ("olist_order_reviews_dataset.csv",  "olist_reviews"),
    ]

    total_rows = 0
    for filename, table_name in tables:
        rows = load_table(filename, table_name, engine)
        total_rows += rows

    print("="*50)
    print(f"Total rows loaded: {total_rows:,}")
    print("Ingestion complete!")
    print("="*50)

if __name__ == "__main__":
    main()