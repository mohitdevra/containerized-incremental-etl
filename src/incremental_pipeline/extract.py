import os
import random
from datetime import datetime, timedelta
import pandas as pd

# Ensure raw data directory exists
RAW_DATA_DIR = "data/raw"
os.makedirs(RAW_DATA_DIR, exist_ok=True)

def generate_mock_batches():
    """
    Simulates e-commerce batch feeds arriving daily.
    Returns the file path of the generated batch.
    """
    # Define a static pool of customers and products for relational consistency
    customers = [
        {"customer_id": "CUST_001", "customer_name": "Alice Smith", "email": "alice@example.com", "signup_date": "2026-01-10"},
        {"customer_id": "CUST_002", "customer_name": "Bob Jones", "email": "bob@example.com", "signup_date": "2026-02-15"},
        {"customer_id": "CUST_003", "customer_name": "Charlie Brown", "email": "charlie@example.com", "signup_date": "2026-03-01"},
    ]
    
    products = [
        {"product_id": "PROD_101", "product_name": "Mechanical Keyboard", "category": "Electronics", "unit_price": 89.99},
        {"product_id": "PROD_102", "product_name": "Wireless Mouse", "category": "Electronics", "unit_price": 45.50},
        {"product_id": "PROD_103", "product_name": "Standing Desk", "category": "Furniture", "unit_price": 299.00},
    ]

    # Let's determine the batch sequence based on existing files in data/raw
    existing_files = [f for f in os.listdir(RAW_DATA_DIR) if f.startswith("batch_") and f.endswith(".parquet")]
        
    batch_id = len(existing_files) + 1
    
    today = datetime.now()
    batch_date = (today - timedelta(days=3 - batch_id)).strftime("%Y-%m-%d")
    
    print(f"Generating mock batch #{batch_id} for date {batch_date}...")

    # Core orders for this batch
    orders_data = []
    
    if batch_id == 1:
        # Batch 1: Brand new orders
        orders_data = [
            {"order_id": "ORD_501", "customer_id": "CUST_001", "product_id": "PROD_101", "quantity": 1, "total_amount": 89.99, "order_status": "pending", "order_timestamp": f"{batch_date} 09:15:00"},
            {"order_id": "ORD_502", "customer_id": "CUST_002", "product_id": "PROD_102", "quantity": 2, "total_amount": 91.00, "order_status": "pending", "order_timestamp": f"{batch_date} 10:30:00"},
            {"order_id": "ORD_503", "customer_id": "CUST_003", "product_id": "PROD_103", "quantity": 1, "total_amount": 299.00, "order_status": "pending", "order_timestamp": f"{batch_date} 11:45:00"},
        ]
        # Inject an accidental duplicate row to test deduplication
        orders_data.append(orders_data[0]) 

    elif batch_id == 2:
        # Batch 2: New orders + STATUS UPDATE for ORD_501 (tests UPSERTS)
        orders_data = [
            {"order_id": "ORD_501", "customer_id": "CUST_001", "product_id": "PROD_101", "quantity": 1, "total_amount": 89.99, "order_status": "shipped", "order_timestamp": f"{batch_date} 09:15:00"}, # Status updated!
            {"order_id": "ORD_504", "customer_id": "CUST_001", "product_id": "PROD_102", "quantity": 1, "total_amount": 45.50, "order_status": "pending", "order_timestamp": f"{batch_date} 14:20:00"},
        ]
    else:
        # Batch 3+: Further progression
        orders_data = [
            {"order_id": "ORD_502", "customer_id": "CUST_002", "product_id": "PROD_102", "quantity": 2, "total_amount": 91.00, "order_status": "delivered", "order_timestamp": f"{batch_date} 16:00:00"}, # Status updated!
            {"order_id": "ORD_505", "customer_id": "CUST_003", "product_id": "PROD_101", "quantity": 2, "total_amount": 179.98, "order_status": "pending", "order_timestamp": f"{batch_date} 17:10:00"},
        ]

    df_orders = pd.DataFrame(orders_data)
    df_customers = pd.DataFrame(customers)
    df_products = pd.DataFrame(products)

    # Save as a structured payload dictionary or individual parquet files
    file_path = os.path.join(RAW_DATA_DIR, f"batch_{batch_id}_{batch_date}.parquet")
    
    # For simplicity in this demo, we package orders into the parquet file 
    # (Dimensions can be bundled or loaded statically)
    df_orders.to_parquet(file_path, index=False)
    
    # Also save static dimension snapshots so the loader can access them
    df_customers.to_parquet("data/raw/dim_customers.parquet", index=False)
    df_products.to_parquet("data/raw/dim_products.parquet", index=False)

    print(f"Batch saved successfully to {file_path}")
    return file_path

if __name__ == "__main__":
    generate_mock_batches()