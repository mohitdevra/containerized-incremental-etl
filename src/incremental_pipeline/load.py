import os
import json
import logging
import pandas as pd
from sqlalchemy import create_engine, text

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Database connection URL from Docker environment
pipeline_user= 'user'
pipeline_password= 'user'
DB_URL = os.getenv("DATABASE_URL", f"postgresql+psycopg2://{pipeline_user}:{pipeline_password}@pipeline_pg:5432/warehouse_db")
STATE_FILE = "data/state.json"

def get_db_engine():
    """Creates and returns a SQLAlchemy database engine."""
    return create_engine(DB_URL)

def init_db():
    """Initializes the Star Schema tables if they do not already exist."""
    engine = get_db_engine()
    logger.info("Initializing database tables...")
    
    ddl_statements = """
    CREATE TABLE IF NOT EXISTS dim_customers (
        customer_id VARCHAR(50) PRIMARY KEY,
        customer_name VARCHAR(100) NOT NULL,
        email VARCHAR(150) NOT NULL,
        signup_date TIMESTAMP NOT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS dim_products (
        product_id VARCHAR(50) PRIMARY KEY,
        product_name VARCHAR(100) NOT NULL,
        category VARCHAR(50) NOT NULL,
        unit_price NUMERIC(10, 2) NOT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS fact_orders (
        order_id VARCHAR(50) PRIMARY KEY,
        customer_id VARCHAR(50) REFERENCES dim_customers(customer_id),
        product_id VARCHAR(50) REFERENCES dim_products(product_id),
        quantity INT NOT NULL,
        total_amount NUMERIC(10, 2) NOT NULL,
        order_status VARCHAR(30) NOT NULL,
        order_timestamp TIMESTAMP NOT NULL,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    with engine.begin() as conn:
        for statement in ddl_statements.strip().split(";"):
            if statement.strip():
                conn.execute(text(statement))
                
    logger.info("Database tables initialized successfully.")

def load_dimensions():
    """Loads static dimension snapshots into PostgreSQL safely."""
    engine = get_db_engine()
    
    # Load customer dimension
    if os.path.exists("data/raw/dim_customers.parquet"):
        df_cust = pd.read_parquet("data/raw/dim_customers.parquet")
        with engine.begin() as conn:
            for _, row in df_cust.iterrows():
                conn.execute(
                    text("""
                        INSERT INTO dim_customers (customer_id, customer_name, email, signup_date)
                        VALUES (:customer_id, :customer_name, :email, :signup_date)
                        ON CONFLICT (customer_id) DO NOTHING;
                    """),
                    row.to_dict()
                )
        logger.info("Customer dimension loaded/verified.")

    # Load product dimension
    if os.path.exists("data/raw/dim_products.parquet"):
        df_prod = pd.read_parquet("data/raw/dim_products.parquet")
        with engine.begin() as conn:
            for _, row in df_prod.iterrows():
                conn.execute(
                    text("""
                        INSERT INTO dim_products (product_id, product_name, category, unit_price)
                        VALUES (:product_id, :product_name, :category, :unit_price)
                        ON CONFLICT (product_id) DO NOTHING;
                    """),
                    row.to_dict()
                )
        logger.info("Product dimension loaded/verified.")

def load_orders_upsert(df: pd.DataFrame):
    """
    Loads transformed orders into PostgreSQL using UPSERT 
    (ON CONFLICT DO UPDATE) to handle status changes safely.
    """
    if df.empty:
        logger.warning("No order rows to load.")
        return

    engine = get_db_engine()
    logger.info(f"Loading {len(df)} orders into fact_orders using UPSERT...")

    with engine.begin() as conn:
        for _, row in df.iterrows():
            conn.execute(
                text("""
                    INSERT INTO fact_orders (order_id, customer_id, product_id, quantity, total_amount, order_status, order_timestamp, updated_at)
                    VALUES (:order_id, :customer_id, :product_id, :quantity, :total_amount, :order_status, :order_timestamp, CURRENT_TIMESTAMP)
                    ON CONFLICT (order_id) 
                    DO UPDATE SET 
                        order_status = EXCLUDED.order_status,
                        total_amount = EXCLUDED.total_amount,
                        updated_at = CURRENT_TIMESTAMP;
                """),
                {
                    "order_id": row["order_id"],
                    "customer_id": row["customer_id"],
                    "product_id": row["product_id"],
                    "quantity": int(row["quantity"]),
                    "total_amount": float(row["total_amount"]),
                    "order_status": row["order_status"],
                    "order_timestamp": row["order_timestamp"]
                }
            )
    logger.info("Successfully loaded and upserted orders into PostgreSQL.")

def update_watermark(file_name: str):
    """Updates the local state file to track the last processed batch."""
    state = {"last_processed_file": file_name, "processed_at": pd.Timestamp.now().isoformat()}
    os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=4)
    logger.info(f"Watermark updated: {file_name}")