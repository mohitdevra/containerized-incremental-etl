import os
import json
import logging
from incremental_pipeline.extract import generate_mock_batches
from incremental_pipeline.transform import transform_orders
from incremental_pipeline.load import init_db, load_dimensions, load_orders_upsert, update_watermark

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

STATE_FILE = "data/state.json"
RAW_DATA_DIR = "data/raw"

def get_last_processed_file():
    if not os.path.exists(STATE_FILE):
        return None
    try:
        with open(STATE_FILE, "r") as f:
            # Check if file is empty
            if not f.read().strip():
                return None
            f.seek(0)
            state = json.load(f)
            return state.get("last_processed_file")
    except json.JSONDecodeError:
        return None

def run_pipeline():
    logger.info("=== Starting Incremental ETL Pipeline Run ===")

    # 1. Ensure raw data directory exists and has at least one batch
    os.makedirs(RAW_DATA_DIR, exist_ok=True)
    existing_files = sorted([f for f in os.listdir(RAW_DATA_DIR) if f.startswith("batch_") and f.endswith(".parquet")])
    
    if not existing_files:
        logger.info("No raw batches found. Generating initial mock batch...")
        generate_mock_batches()
        existing_files = sorted([f for f in os.listdir(RAW_DATA_DIR) if f.startswith("batch_") and f.endswith(".parquet")])
    else:
        logger.info(f"Found {len(existing_files)} existing raw batch files. Proceeding with incremental processing.")
        generate_mock_batches()  # Generate a new batch for testing incremental loads
        existing_files = sorted([f for f in os.listdir(RAW_DATA_DIR) if f.startswith("batch_") and f.endswith(".parquet")])

    # 2. Check Watermark State to find unprocessed files (Incremental Loading Logic)
    last_processed = get_last_processed_file()
    
    unprocessed_files = []
    if last_processed is None:
        unprocessed_files = existing_files
    else:
        # Find files that come alphabetically/chronologically after the last processed file
        unprocessed_files = [f for f in existing_files if f > last_processed]

    if not unprocessed_files:
        logger.info("Pipeline is up to date! No new batch files to process. (Tip: run extract.py or generate a new batch to test incremental loads).")
        return

    # 3. Initialize Database & Static Dimensions
    init_db()
    load_dimensions()

    # 4. Process each new batch sequentially
    for file_name in unprocessed_files:
        file_path = os.path.join(RAW_DATA_DIR, file_name)
        logger.info(f"Processing new incremental batch: {file_name}")

        try:
            # Transform: Clean, deduplicate, and return DataFrame
            clean_df = transform_orders(file_path)

            # Load: Upsert clean data into PostgreSQL warehouse
            load_orders_upsert(clean_df)

            # Update Watermark State
            update_watermark(file_name)
            logger.info(f"Successfully finished processing batch: {file_name}")

        except Exception as e:
            logger.error(f"Pipeline failed while processing {file_name}: {e}")
            raise e

    logger.info("=== Incremental ETL Pipeline Completed Successfully ===")

if __name__ == "__main__":
    run_pipeline()