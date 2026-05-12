# E-commerce medallion pipeline

## Project overview

An end-to-end data pipeline built on the medallion architecture. It ingests clickstream events, processes them across Bronze, Silver, and Gold layers with Apache Spark and Delta Lake on MinIO, enriches events with customer data from Neon Postgres, loads them into DuckDB, runs daily schedules with Apache Airflow 3, builds a Kimball star schema with dbt Core, and displays dashboards in Metabase.

The pipeline ingests raw clickstream logs for views, cart additions, and purchases, then joins them with CRM data to track sales, cart abandonment funnels, and customer loyalty tier changes over time.

## Visual demonstration and results

The pipeline delivers analytical metrics across sales funnels, customer loyalty transitions, and marketing channels, queryable directly through DuckDB and visual dashboards in Metabase.

![E-commerce analytics and loyalty intelligence dashboard](docs/images/analytics_dashboard_overview.png)

### End-to-end event trace

```
Raw Clickstream (data/landing/)
  │
  ▼  PySpark partition splitter
Snappy Parquet Staging (year=2020/month=01/day=01)
  │
  ▼  MinIO S3 upload & Spark Delta MERGE
Silver Lakehouse (s3a://ecommerce-silver/ecommerce_events)
  │
  ▼  DuckDB delta_scan() extension + Neon Postgres CRM sync
DuckDB OLAP Warehouse (data/gold_warehouse.duckdb)
  │
  ▼  dbt Core topological build (32 tests + SCD2 snapshots)
Gold Star Schema (fact_sales, fact_cart_abandonment, dim_users_loyalty)
  │
  ▼  Metabase BI (:3000)
Conversion Funnel, RFM Loyalty Progression, and AOV Analytics
```

## Architecture and tech stack

```mermaid
flowchart TD
    subgraph Sources [Data Sources]
        clickstream["Raw Clickstream Logs<br/>(Daily Parquet)"]:::source
        crm_db["Neon Postgres CRM<br/>(User Loyalty)"]:::crm
    end

    subgraph Bronze [Bronze Layer]
        bronze_s3["MinIO S3 Bucket<br/>(ecommerce-bronze)"]:::bronze
    end

    subgraph Spark [Processing Engine]
        spark_job["Apache Spark 4.0<br/>(Clean, Quarantine, Enrich & Join)"]:::spark
        quarantine["MinIO S3 Quarantine<br/>(Malformed Records)"]:::quarantine
    end

    subgraph Silver [Silver Layer]
        silver_s3["MinIO S3 Delta Lake<br/>(ecommerce-silver)"]:::silver
    end

    subgraph DW [Data Warehouse]
        duckdb["DuckDB OLAP DW<br/>(Silver & CRM Tables)"]:::duckdb
        dbt["dbt-duckdb Core<br/>(Topological Build & 32 Tests)"]:::gold
    end

    subgraph Viz [Analytics & Docs]
        metabase["Metabase BI Platform<br/>(Dashboards)"]:::viz
        dbt_docs["dbt Data Docs<br/>(Lineage & Data Dictionary)"]:::viz
    end

    %% Flow lines
    clickstream -->|Daily Ingestion| bronze_s3
    bronze_s3 -->|Spark Read| spark_job
    crm_db -.->|JDBC Read| spark_job
    spark_job -->|Route Invalid Rows| quarantine
    spark_job -->|ACID Delta MERGE| silver_s3

    silver_s3 -->|delta_scan extension| duckdb
    crm_db -.->|psycopg2 Sync| duckdb

    dbt -->|Transform & Snapshot| duckdb
    duckdb -->|Query Gold Schema| metabase
    dbt -.->|Document Lineage| dbt_docs

    %% Style Classes
    classDef source fill:#E5E7EB,stroke:#9CA3AF,color:#1F2937,stroke-width:2px
    classDef crm fill:#D1FAE5,stroke:#34D399,color:#065F46,stroke-width:2px
    classDef bronze fill:#FEF3C7,stroke:#FBBF24,color:#78350F,stroke-width:2px
    classDef spark fill:#FFEDD5,stroke:#FB923C,color:#7C2D12,stroke-width:2px
    classDef quarantine fill:#FEE2E2,stroke:#EF4444,color:#991B1B,stroke-width:2px
    classDef silver fill:#E0F2FE,stroke:#38BDF8,color:#0369A1,stroke-width:2px
    classDef duckdb fill:#FFFBEB,stroke:#F59E0B,color:#92400E,stroke-width:2px
    classDef gold fill:#FEE2E2,stroke:#F87171,color:#7F1D1D,stroke-width:2px
    classDef viz fill:#F3E8FF,stroke:#C084FC,color:#581C87,stroke-width:2px
```

- Orchestration: ![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.0.0-017CEE?style=flat&logo=apacheairflow&logoColor=white) (LocalExecutor, TaskFlow API, standalone DAG processor)
- Distributed processing: ![Apache Spark](https://img.shields.io/badge/Apache%20Spark-4.0.1-E25A1C?style=flat&logo=apachespark&logoColor=white) (partition tuning, Delta merge, JDBC connector)
- Storage layer: ![Delta Lake](https://img.shields.io/badge/Delta%20Lake-4.0.0-00ADD8?style=flat&logo=delta-lake&logoColor=white) + ![MinIO](https://img.shields.io/badge/MinIO-S3%20Compatible-C72C48?style=flat&logo=minio&logoColor=white)
- CRM database: ![Neon Postgres](https://img.shields.io/badge/Neon%20Postgres-Serverless%20Cloud-00E599?style=flat&logo=postgresql&logoColor=white)
- Analytical warehouse: ![DuckDB](https://img.shields.io/badge/DuckDB-1.1.0-FFF000?style=flat&logo=duckdb&logoColor=black) (`delta_scan` extension)
- Transformations and testing: ![dbt Core](https://img.shields.io/badge/dbt%20Core-1.9.2-FF694B?style=flat&logo=dbt&logoColor=white) (`dbt-duckdb` adapter)
- Dashboards: ![Metabase](https://img.shields.io/badge/Metabase-v0.50.27-509EE3?style=flat&logo=metabase&logoColor=white)
- Configuration: ![Pydantic](https://img.shields.io/badge/Pydantic-v2.10-E92063?style=flat&logo=pydantic&logoColor=white) (`pydantic-settings`)
- Tests: ![pytest](https://img.shields.io/badge/pytest-8%20tests%20passing-0A9EDC?style=flat&logo=pytest&logoColor=white)
- Containers: ![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat&logo=docker&logoColor=white)

## Data modeling and star schema

The gold layer uses a Kimball star schema for analytical queries, conversion funnels, and customer segmentation.

```mermaid
erDiagram
    DIM_USERS_LOYALTY ||--o{ FACT_SALES : "places_order"
    DIM_PRODUCTS ||--o{ FACT_SALES : "contains_product"
    DIM_USERS_LOYALTY ||--o{ FACT_CART_ABANDONMENT : "abandons_cart"
    DIM_PRODUCTS ||--o{ FACT_CART_ABANDONMENT : "abandoned_item"
    DIM_USERS_LOYALTY ||--o{ SNAP_USERS_LOYALTY : "tracks_history"
    SNAP_USERS_LOYALTY ||--o{ FACT_LOYALTY_PROGRESSION : "calculates_velocity"

    DIM_USERS_LOYALTY {
        bigint user_id PK "Natural User Identifier"
        string loyalty_tier "Dynamic Tier (Member/Silver/Gold/Platinum)"
        string crm_loyalty_tier "Original Seeded Tier from Neon CRM"
        date signup_date "Account Registration Date"
        string acquisition_channel "Marketing Source (Organic, Paid Search, Social)"
        bigint total_sessions "Total Unique Session Count"
        bigint total_orders "Total Completed Orders"
        decimal total_spend_usd "Total Accumulated Lifetime Spend"
        decimal avg_order_value "Average Order Value (AOV)"
        timestamp first_active_time "User First Click Timestamp"
        timestamp last_active_time "User Last Activity Timestamp"
        timestamp first_purchase_at "First Order Timestamp"
        timestamp last_purchase_at "Most Recent Order Timestamp"
    }

    DIM_PRODUCTS {
        bigint product_id PK "Natural Product Identifier"
        string category "Cleaned Primary Category"
        string sub_category "Parsed Sub-Category Level"
        string brand "Cleaned Brand Name"
    }

    FACT_SALES {
        string sale_id PK "Surrogate Key: MD5(event_time + user_id + product_id + session)"
        timestamp event_time "Purchase Timestamp (UTC)"
        bigint user_id FK "Reference to DIM_USERS_LOYALTY"
        bigint product_id FK "Reference to DIM_PRODUCTS"
        string brand "Product Brand"
        decimal price "Transaction Amount (USD)"
        string user_session "Session Identifier"
        string loyalty_tier "Denormalized Tier for Fast Aggregation"
        string acquisition_channel "Denormalized Marketing Channel"
    }

    FACT_CART_ABANDONMENT {
        string abandonment_id PK "Surrogate Key: MD5(session + product_id + cart_time)"
        bigint user_id FK "Reference to DIM_USERS_LOYALTY"
        string user_session "Session Identifier"
        bigint product_id FK "Reference to DIM_PRODUCTS"
        string brand "Product Brand"
        decimal price "Product Unit Price"
        timestamp cart_time "Cart Addition Timestamp (UTC)"
        string loyalty_tier "Denormalized Customer Loyalty Tier"
        string acquisition_channel "Denormalized Customer Channel"
    }

    SNAP_USERS_LOYALTY {
        bigint user_id FK "User Identifier"
        string loyalty_tier "Snapshot Loyalty Tier"
        string crm_loyalty_tier "CRM Loyalty Tier"
        bigint total_orders "Total Orders at Snapshot"
        decimal total_spend_usd "Total Spend at Snapshot"
        decimal avg_order_value "AOV at Snapshot"
        timestamp snapshot_at "Snapshot Generation Time"
        timestamp dbt_valid_from "SCD2 Window Start"
        timestamp dbt_valid_to "SCD2 Window End (NULL if current)"
    }

    FACT_LOYALTY_PROGRESSION {
        string progression_id PK "Surrogate Key: MD5(user_id + current_tier + dbt_valid_from)"
        bigint user_id FK "Reference to DIM_USERS_LOYALTY"
        string previous_tier "Previous Loyalty Tier"
        string current_tier "Current Loyalty Tier"
        string transition_type "INITIAL | UPGRADE | DOWNGRADE | RETAIN"
        bigint days_in_previous_tier "Upgrade/Downgrade Velocity (Days)"
        timestamp transitioned_at "Tier Change Timestamp"
        bigint total_orders "Total Orders at Transition"
        decimal total_spend_usd "Total Spend at Transition"
    }
```

## Medallion data contract

| Layer | Storage engine and path | Data format | Schema and grain | Ingestion and transformation mechanism | Idempotency strategy |
| :--- | :--- | :---: | :--- | :--- | :--- |
| Landing | `data/landing/` | `.csv.gz` | Raw clickstream events stream | PySpark partition splitter (`raw_to_bronze_prep.py`) | Partitioned write by `year/month/day` |
| Bronze | MinIO `s3a://ecommerce-bronze/` | Snappy Parquet | Daily partitioned clickstream logs | S3 Boto3 uploader (`upload_to_bronze.py`) | Overwrite partition per execution date |
| Silver | MinIO `s3a://ecommerce-silver/` | Delta Lake | Cleaned, deduplicated, enriched with CRM | PySpark Delta MERGE + Quarantine routing (`bronze_to_silver.py`) | Delta ACID MERGE on composite key (`session + time + product + type`) |
| Warehouse | `data/gold_warehouse.duckdb` | DuckDB Columnar | `silver.ecommerce_events`, `crm.user_loyalty` | DuckDB Delta Engine (`silver_to_olap.py`) | Atomic SQL Transaction (`BEGIN...COMMIT`) with date partition delete/insert |
| Gold | `data/gold_warehouse.duckdb` | DuckDB Views/Tables | Kimball Fact & Dimension Star Schema | dbt Core topological build (`dbt build --profiles-dir .`) | Incremental unique keys (`is_incremental()`) & SCD2 Snapshots |

## Data quality tests

The pipeline runs 32 tests in dbt with `--fail-fast`. All assertions run with error severity: if an upstream staging model fails a constraint check, dbt halts execution before downstream fact tables are built. Failed rows are stored in DuckDB audit tables for inspection.

| Model and source target | Column and scope | Test assertion type | Validation logic |
| :--- | :--- | :---: | :--- |
| `silver.ecommerce_events` | `event_time`, `event_type`, `user_id`, `product_id`, `price` | `not_null` (5 columns) | Enforces non-null critical event attributes at Silver layer |
| `crm.user_loyalty` | `user_id` | `not_null`, `unique` | Validates single-row CRM user profile constraint |
| `crm.user_loyalty` | `loyalty_tier` | `not_null`, `accepted_values` | Allowed values: `['Member', 'Silver', 'Gold', 'Platinum']` |
| `dim_users_loyalty` | `user_id` | `not_null`, `unique` | Validates customer dimension primary key uniqueness |
| `dim_users_loyalty` | `loyalty_tier` | `not_null`, `accepted_values` | Validates computed dynamic RFM loyalty tier validity |
| `dim_users_loyalty` | `total_spend_usd`, `total_orders` | `not_null` (2 columns) | Validates non-null spending and order metrics |
| `dim_products` | `product_id` | `not_null`, `unique` | Ensures product catalog deduplication |
| `fact_sales` | `sale_id` | `not_null`, `unique` | Purchase fact record uniqueness |
| `fact_sales` | `user_id` | `relationships` | Referential integrity foreign key check against `dim_users_loyalty` |
| `fact_sales` | `product_id` | `relationships` | Referential integrity foreign key check against `dim_products` |
| `fact_cart_abandonment` | `abandonment_id` | `not_null`, `unique` | Abandonment transaction surrogate key uniqueness |
| `fact_cart_abandonment` | `user_id` | `relationships` | Referential integrity check against `dim_users_loyalty` |
| `fact_cart_abandonment` | `product_id` | `relationships` | Referential integrity check against `dim_products` |
| `fact_loyalty_progression` | `progression_id` | `not_null`, `unique` | Surrogate key uniqueness for loyalty progression event |
| `fact_loyalty_progression` | `user_id` | `relationships` | Referential integrity check against `dim_users_loyalty` |
| `fact_loyalty_progression` | `current_tier` | `not_null`, `accepted_values` | Allowed values: `['Member', 'Silver', 'Gold', 'Platinum']` |
| `fact_loyalty_progression` | `transition_type` | `not_null`, `accepted_values` | Allowed values: `['INITIAL', 'UPGRADE', 'DOWNGRADE', 'RETAIN']` |

## Pipeline workflow

```
[Raw splitting and CRM seed] -> [MinIO Bronze upload] -> [PySpark Bronze-to-Silver] -> [DuckDB OLAP sync] -> [dbt build and snapshots] -> [Metabase BI and docs]
```

### 1. Raw data preparation and CRM seeding (one-time setup)
- `scripts/raw_to_bronze_prep.py`: Reads raw `.csv.gz` clickstream archives with PySpark and partitions them into Snappy-compressed daily Parquet files under `data/staging/`.
- `scripts/bootstrap_crm_database.py`: Scans staging partitions for distinct user IDs and inserts synthetic loyalty profiles (tiers and acquisition channels) into `crm.user_loyalty` on Neon Postgres.

### 2. Daily ingestion with Airflow 3
- `scripts/upload_to_bronze.py`: Uploads the daily Parquet partition (`{{ ds }}`) from staging to the MinIO `ecommerce-bronze` bucket.
- `scripts/bronze_to_silver.py`:
  - Reads the day's Parquet files from Bronze storage.
  - Quarantines records with missing prices, timestamps, or identifiers to an S3 quarantine path.
  - Fetches customer loyalty tiers and acquisition channels from Neon Postgres via JDBC.
  - Merges the enriched records into the Delta table at `s3a://ecommerce-silver/ecommerce_events` with `spark.sql.shuffle.partitions = 4` to minimize shuffle overhead during merges.
- `scripts/silver_to_olap.py`:
  - Queries the Silver Delta table using DuckDB's `delta_scan()` extension, which resolves active files through `_delta_log` and ignores tombstoned files from past merges.
  - Syncs the latest `crm.user_loyalty` records from Postgres into DuckDB.
  - Overwrites the target date partition inside an atomic SQL transaction.

### 3. Gold layer transformations and testing (`dbt-duckdb`)
- Runs `dbt build --fail-fast --store-failures --profiles-dir . && dbt docs generate --profiles-dir .`.
- Materializes dimensional models and the `snap_users_loyalty` SCD Type 2 snapshot to track loyalty transitions over time.
- Evaluates 32 schema tests. If a staging model violates a test assertion, dbt stops the run and stores the failing rows in DuckDB audit tables.

### 4. Metabase dashboards
- Runs at `http://localhost:3000` via Docker Compose.
- Mounts `data/gold_warehouse.duckdb` read-only and connects to Neon Postgres for visual KPI reports.

### 5. Documentation with dbt docs
- Generated after `dbt build` completes in Airflow.
- Served at `http://localhost:8081` by the `dbt-docs` container, displaying schemas, columns, and model lineage.

## Project structure

```
ecommerce-medallion-pipeline/
│
├── dags/
│   └── dag.py                         # Airflow 3 DAG (Incremental TaskFlow + BashOperators)
│
├── scripts/                           # Python and PySpark execution scripts
│   ├── config/                        # Centralized settings & environment configuration
│   │   ├── __init__.py
│   │   └── settings.py                # Pydantic BaseSettings loaded from .env
│   ├── utils/                         # Shared utility modules
│   │   ├── __init__.py
│   │   ├── logger.py                  # Console and rotating file logging setup
│   │   ├── db.py                      # psycopg2 context manager
│   │   └── spark.py                   # Pre-configured PySpark session generator with partition tuning
│   │
│   ├── raw_to_bronze_prep.py          # PySpark job to partition raw CSV events locally
│   ├── bootstrap_crm_database.py      # Seeds extracted CRM users to Neon Postgres
│   ├── upload_to_bronze.py            # Uploads daily staging parquet to MinIO Bronze bucket
│   ├── bronze_to_silver.py            # PySpark: Reads Bronze S3, joins CRM JDBC, writes Silver Delta
│   └── silver_to_olap.py              # DuckDB Engine: delta_scan() Silver Lake & Syncs Neon CRM into DuckDB DW
│
├── dbt/                               # Root dbt project (dbt-duckdb)
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_events.sql         # Cleaned clickstream view with typed columns
│   │   │   └── stg_user_loyalty.sql   # CRM loyalty profiles staging view
│   │   └── gold/
│   │       ├── dim_products.sql       # Unique product categories & brands (deduplicated)
│   │       ├── dim_users_loyalty.sql  # User dimension with dynamic RFM tier calculation & CRM profiles
│   │       ├── fact_sales.sql         # Deduplicated purchase transaction records (incremental)
│   │       ├── fact_cart_abandonment.sql # Cart additions without matching purchase
│   │       ├── fact_loyalty_progression.sql # SCD Type 2 tier transition events & upgrade velocity
│   │       └── schema.yml             # Schema constraints & data quality test assertions
│   ├── snapshots/
│   │   └── snap_users_loyalty.sql     # dbt SCD Type 2 snapshot for historical tier tracking
│   ├── dbt_project.yml
│   └── profiles.yml                   # dbt profile configuration for DuckDB
│
├── conftest.py                        # Root sys.path & pytest configuration
├── tests/                             # Automated unit test suite
│   ├── test_crm_bootstrap.py          # Tests CRM bootstrap extraction and error boundaries
│   ├── test_silver_to_olap.py         # Tests DuckDB atomic transactions and rollback
│   └── test_utils.py                  # Tests config constants, singleton identity, and logger
│
├── data/
│   ├── landing/                       # Landing zone for raw clickstream gzip files
│   ├── staging/                       # Staging zone for daily partitioned Snappy Parquet files
│   └── gold_warehouse.duckdb          # DuckDB Data Warehouse file
│
├── docs/
│   └── adversarial_review.md          # Architectural review report & design decisions
│
├── dockerfile                         # Custom Airflow 3 image (adds JRE 17, Spark 4.0, dbt & Python libs)
├── docker-compose.yml                 # Airflow 3 stack, MinIO S3, MinIO MC, Metabase, dbt-docs
├── requirements.txt                   # Python dependencies
└── .env.example                       # Template for environment variables
```

## How to run

### 1. Clone and configure

```bash
git clone <your-repo-url>
cd ecommerce-medallion-pipeline
cp .env.example .env
# Edit .env with your Neon Postgres and MinIO credentials
```

### 2. Set up environment and run tests

```bash
# Create and activate a virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Run unit tests
pytest -v tests/
```

### 3. Initialize data

Place raw `.csv.gz` clickstream files under `data/landing/`, then run:

```bash
# Split raw clickstream into daily partitioned Parquet files
python scripts/raw_to_bronze_prep.py

# Seed CRM user loyalty data to Neon Postgres
python scripts/bootstrap_crm_database.py
```

### 4. Start Docker services

```bash
docker compose up -d
```

Docker Compose starts these services:
- `minio` and `minio-mc`: MinIO console at `http://localhost:9001` (creates `ecommerce-bronze` and `ecommerce-silver` buckets).
- `postgres-airflow`: Metadata database for Airflow.
- `airflow-init`: Runs database migrations (`airflow db migrate`).
- `airflow-api-server`, `airflow-dag-processor`, and `airflow-scheduler`: Airflow 3 runtime.
- `metabase`: Analytics dashboard at `http://localhost:3000`.
- `dbt-docs`: Documentation server at `http://localhost:8081`.

### 5. Run the Airflow DAG

Log in at http://localhost:8080 with username `admin`.

#### Trigger via CLI
```bash
docker exec -it airflow-scheduler airflow dags trigger --logical-date "2020-01-01T08:00:00+07:00" ecommerce_medallion_pipeline
```

#### Trigger via web UI
1. Open http://localhost:8080.
2. Select Trigger > Trigger DAG w/ config on `ecommerce_medallion_pipeline`.
3. Set Logical Date to `2020-01-01 08:00:00` and click Trigger.

### 6. Connect Metabase

Open http://localhost:3000 to configure Metabase:
1. Complete the onboarding wizard.
2. Add a DuckDB connection pointing to `/data/gold_warehouse.duckdb`.
3. Query the gold models: `dim_users_loyalty`, `dim_products`, `fact_sales`, `fact_cart_abandonment`, and `fact_loyalty_progression`.

### 7. View dbt documentation

For Docker, open http://localhost:8081 to view documentation and model lineage after the Airflow DAG completes.

For a local CLI outside Docker:
```bash
cd dbt && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir .
```
