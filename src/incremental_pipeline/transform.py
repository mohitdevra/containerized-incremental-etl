import os
import logging
import pandas as pd

# Configure logging for professional tracking
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

def transform_orders(file_path: str) -> pd.DataFrame:
    """
    Reads a raw Parquet batch file, performs deduplication, enforces data types,
    and handles basic data validation.
    """
    logger.info(f"Starting transformation for file: {file_path}")
    
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Raw file not found: {file_path}")

    # 1. Read raw Parquet data
    df = pd.read_parquet(file_path)
    initial_count = len(df)
    logger.info(f"Loaded {initial_count} raw rows.")

    # 2. Deduplication Logic
    # Drop rows that are exact duplicates or share the same order_id within the batch
    df = df.drop_duplicates(subset=["order_id"], keep="last")
    dedup_count = len(df)
    
    if initial_count > dedup_count:
        logger.info(f"Deduplication cleaned {initial_count - dedup_count} duplicate row(s).")
    else:
        logger.info("No duplicates found in this batch.")

    # 3. Type Casting & Schema Enforcement
    df["order_timestamp"] = pd.to_datetime(df["order_timestamp"])
    df["total_amount"] = pd.to_numeric(df["total_amount"], errors="coerce")
    df["quantity"] = pd.to_numeric(df["quantity"], downcast="integer")
    
    # Ensure string fields are clean strings
    string_cols = ["order_id", "customer_id", "product_id", "order_status"]
    for col in string_cols:
        df[col] = df[col].astype(str).str.strip()

    # 4. Basic Null Check / Quality Gate
    df = df.dropna(subset=["order_id", "customer_id", "product_id"])
    
    logger.info(f"Transformation complete. Clean rows ready for load: {len(df)}")
    return df

if __name__ == "__main__":
    # Quick local test if run directly
    raw_dir = "data/raw"
    if os.path.exists(raw_dir):
        batch_files = [os.path.join(raw_dir, f) for f in os.listdir(raw_dir) if f.startswith("batch_")]
        if batch_files:
            latest_file = sorted(batch_files)[-1]
            transform_orders(latest_file)
        else:
            logger.warning("No batch files found in data/raw to transform.")