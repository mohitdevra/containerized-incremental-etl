Markdown
# Containerized Incremental ETL Pipeline

A containerized, end-to-end incremental ETL pipeline built with **Python**, **Pandas**, **PyArrow (Parquet)**, **PostgreSQL**, **SQLAlchemy**, **uv**, and **Docker Compose**.

The pipeline simulates daily arriving e-commerce order batches, processes only unseen files using a file-based watermark state, deduplicates and validates records in transit, and loads them into a **Star Schema** data warehouse using **idempotent upserts** so order status updates are reflected without duplicating records.

---

## Architecture & Data Flow

```text
+-------------------------------------------------------------------+
|                     Docker Compose Network                        |
|                                                                   |
|  +---------------------------+      +--------------------------+  |
|  |       pipeline_app        |      |       pipeline_pg        |  |
|  |  (Python 3.11 + uv)       |      |  (PostgreSQL 15 Alpine)  |  |
|  |                           |      |                          |  |
|  | 1. Extract (extract.py)   |      |  warehouse_db            |  |
|  |    Generates Parquet      |      |  +--------------------+  |  |
|  |    batches & dimensions   |      |  | dim_customers      |  |  |
|  |            |              |      |  | dim_products       |  |  |
|  |            v              |      |  | fact_orders        |  |  |
|  | 2. Watermark Check        |      |  +--------------------+  |  |
|  |    Reads data/state.json  |      |            ^             |  |
|  |    Filters unseen batches |      |            |             |  |
|  |            |              |      |    Named Volume (pgdata) |  |
|  |            v              |      +------------|-------------+  |
|  | 3. Transform              |                   |                |
|  |    (transform.py)         |                   |                |
|  |    Deduplicate, cast      |                   |                |
|  |    types, drop nulls      |                   |                |
|  |            |              |                   |                |
|  |            v              |                   |                |
|  | 4. Load (load.py) --------+---- SQLAlchemy ---+                |
|  |    Transactional UPSERT   |   (ON CONFLICT DO UPDATE)          |
|  |            |              |                                    |
|  |            v              |                                    |
|  | 5. Update Watermark       |                                    |
|  |    Writes data/state.json |                                    |
|  +------------+--------------+                                    |
|               |                                                   |
+---------------|---------------------------------------------------+
                | Bind Mount (./data:/app/data)
                v
   Host Storage: data/raw/*.parquet & data/state.json
Core Data Engineering Concepts Implemented
Incremental Processing (Watermarking): Tracks the last successfully processed batch filename and timestamp in data/state.json. On subsequent runs, previously processed Parquet files are skipped by comparing filenames against the saved watermark.

Idempotent Upserts: Uses PostgreSQL INSERT ... ON CONFLICT (order_id) DO UPDATE for facts and ON CONFLICT DO NOTHING for static dimensions, ensuring re-runs never produce duplicate rows and late-arriving status changes (pending → shipped → delivered) update existing records cleanly.

Dimensional Modeling (Star Schema): Separates transactional metrics (fact_orders) from descriptive entities (dim_customers, dim_products) with primary and foreign key constraints.

Columnar Staging Layer: Persists raw batches and dimension snapshots as Apache Parquet files (pyarrow) rather than flat CSVs.

Data Quality & Transformation Gates: Performs intra-batch deduplication (keep="last"), explicit schema/type casting, string whitespace trimming, and non-null checks on key columns before loading.

Transactional Integrity: Executes DDL initialization, dimension loads, and fact upserts inside SQLAlchemy transaction blocks (engine.begin()), updating the watermark only after a batch commits successfully.

Production-Style Containerization: Uses multi-container orchestration via Docker Compose with PostgreSQL pg_isready healthchecks (condition: service_healthy), deterministic builds via uv sync --frozen, named volumes for database persistence, and bind mounts for raw/state files.

Tech Stack
Layer	Technology	Purpose
Language	Python 3.11	Core ETL application runtime
Dependency Management	uv (pyproject.toml, uv.lock)	Fast, reproducible virtual environments and builds
Data Processing	Pandas, PyArrow	Parquet I/O, deduplication, type enforcement
Data Warehouse	PostgreSQL 15 (postgres:15-alpine)	Relational Star Schema target database
Database Connectivity	SQLAlchemy, psycopg2-binary	Connection pooling, transactional SQL execution
Containerization	Docker, Docker Compose	Isolated, reproducible multi-service execution
Project Structure
Plaintext
containerized-incremental-etl/
├── data/
│   ├── raw/                        # Generated Parquet batches & dimension snapshots
│   └── state.json                  # Watermark metadata (last_processed_file, processed_at)
├── src/
│   └── incremental_pipeline/
│       ├── __init__.py
│       ├── extract.py              # Mock e-commerce batch & dimension Parquet generator
│       ├── transform.py            # Deduplication, type casting, and null quality checks
│       ├── load.py                 # Star Schema DDL, idempotent upserts, watermark updates
│       └── main.py                 # Pipeline orchestrator & incremental file filtering
├── Dockerfile                      # Python 3.11 + uv application image
├── docker-compose.yml              # Multi-container Postgres + ETL app configuration
├── pyproject.toml                  # Project metadata and dependencies
├── uv.lock                         # Locked dependency graph
└── README.md
Data Model (Star Schema)
The pipeline automatically initializes three tables inside the warehouse_db database on startup:

dim_customers
Column	Type	Constraints
customer_id	VARCHAR(50)	PRIMARY KEY
customer_name	VARCHAR(100)	NOT NULL
email	VARCHAR(150)	NOT NULL
signup_date	TIMESTAMP	NOT NULL
created_at	TIMESTAMP	DEFAULT CURRENT_TIMESTAMP
dim_products
Column	Type	Constraints
product_id	VARCHAR(50)	PRIMARY KEY
product_name	VARCHAR(100)	NOT NULL
category	VARCHAR(50)	NOT NULL
unit_price	NUMERIC(10, 2)	NOT NULL
created_at	TIMESTAMP	DEFAULT CURRENT_TIMESTAMP
fact_orders
Column	Type	Constraints
order_id	VARCHAR(50)	PRIMARY KEY
customer_id	VARCHAR(50)	REFERENCES dim_customers(customer_id)
product_id	VARCHAR(50)	REFERENCES dim_products(product_id)
quantity	INT	NOT NULL
total_amount	NUMERIC(10, 2)	NOT NULL
order_status	VARCHAR(30)	NOT NULL
order_timestamp	TIMESTAMP	NOT NULL
updated_at	TIMESTAMP	DEFAULT CURRENT_TIMESTAMP
How the Incremental Simulation Works
Each execution of the pipeline generates the next sequential Parquet batch in data/raw/ and processes only batches newer than the watermark stored in data/state.json:

Run	Generated File Pattern	Records & Behavior Tested
Run 1	batch_1_<date>.parquet	Inserts 3 new orders (ORD_501, ORD_502, ORD_503) plus an intentional duplicate of ORD_501 to test intra-batch deduplication. Also writes dim_customers.parquet and dim_products.parquet.
Run 2	batch_2_<date>.parquet	Skips Batch 1 via watermark. Inserts ORD_504 and updates ORD_501 status from pending to shipped to test PostgreSQL UPSERTs.
Run 3+	batch_3_<date>.parquet	Skips Batches 1–2. Inserts ORD_505 and updates ORD_502 status from pending to delivered.
Getting Started
Prerequisites
Docker and Docker Compose installed locally.

Port 5432 available on your host machine (used by the PostgreSQL container).

1. Clone the Repository
Bash
git clone [https://github.com/mohitdevra/containerized-incremental-etl.git](https://github.com/mohitdevra/containerized-incremental-etl.git)
cd containerized-incremental-etl
2. Run the First Batch
Build the application image, start PostgreSQL, wait for the healthcheck to pass, and execute the first ETL run:

Bash
docker compose up --build
After completion, check data/state.json—it will record batch_1_<date>.parquet as the watermark.

3. Test Incremental Loading & Upserts
Run the pipeline again to generate and process Batch 2 (skipping Batch 1 automatically):

Bash
docker compose up app
Run it a third time to process Batch 3 and verify ORD_502 transitions to delivered.

4. Inspect the Warehouse in PostgreSQL
Connect directly to the running PostgreSQL container to verify the Star Schema tables and upsert results:

Bash
docker exec -it pipeline_pg psql -U user -d warehouse_db
Run a sample analytical join inside psql:

SQL
SELECT
    f.order_id,
    c.customer_name,
    p.product_name,
    f.quantity,
    f.total_amount,
    f.order_status,
    f.updated_at
FROM fact_orders f
JOIN dim_customers c ON f.customer_id = c.customer_id
JOIN dim_products p ON f.product_id = p.product_id
ORDER BY f.order_id;
5. Clean Up
Stop containers while keeping database data intact:

Bash
docker compose down
Reset everything (containers, PostgreSQL volume, and local state) for a fresh Run 1:

Bash
docker compose down -v
rm -rf data/raw/*.parquet data/state.json
Configuration
Default database settings configured in docker-compose.yml and load.py:

Setting	Default Value
Database Host	pipeline_pg (Docker network) / localhost (host access)
Port	5432
Database Name	warehouse_db
Username / Password	user / user
Override Env Var	DATABASE_URL
Planned Improvements
Zero-padded batch naming (batch_0001_<date>.parquet) so lexicographical watermark comparison scales cleanly past Batch 9.

Set-based bulk upserts using temporary staging tables or psycopg2.extras.execute_values instead of row-by-row iteration for high-volume datasets.

Externalized secrets via .env files (excluded from version control).

Automated testing with pytest covering deduplication edge cases, schema casting, and watermark recovery.

Workflow scheduling via Apache Airflow or Kestra instead of manual container triggers.


---

### Quick Data Engineer Review (4 Small Fixes Worth Making Before Sharing on LinkedIn/Resume)

Your project already nails the right foundational concepts for an entry-level DE portfolio (healthchecks, `uv` lockfiles, Star Schema, idempotent upserts, and watermarking). A few real-world things a senior reviewer would spot if they read the code closely:

1. **Batch sorting bug past Batch 9 (`main.py` & `extract.py`):** Right now files are named `batch_1_...`, `batch_2_...` and compared as strings (`f > last_processed`). Once you hit `batch_10_...`, Python evaluates `"batch_10" < "batch_2"`, so Batch 10 would be silently skipped. Changing `batch_{batch_id}` to `batch_{batch_id:04d}` fixes it in one line.
2. **Unused env vars in `docker-compose.yml`:** `docker-compose.yml` defines `DB_HOST`, `DB_USER`, etc., while `load.py` looks for `DATABASE_URL` and falls back to hardcoded credentials pointing at `pipeline_pg`. Passing `DATABASE_URL=postgresql+psycopg2://user:user@postgres:5432/warehouse_db` in `docker-compose.yml` (or reading `DB_HOST`/`DB_USER` in `load.py`) aligns the two cleanly. Also double-check the YAML indentation under `ports:`, `volumes:`, and `environment:` in `docker-compose.yml`—make sure the `-` items are indented under their parent keys[cite: 1].
3. **Update `pyproject.toml` description:** It still says `description = "Add your description here"`. Swapping in a one-liner like `"Containerized incremental e-commerce ETL pipeline with PostgreSQL and Parquet"` makes the repo look finished.
4. **Add `.gitignore` for `data/raw/` and `data/state.json` (or keep only sample metadata):** Keeping generated runtime files out of git history—or intentionally documenting sample data—keeps the repo tidy when people clone it.

Want me to help you refactor any of those four items right now, or draft a short LinkedIn/resume bullet set for this project?
