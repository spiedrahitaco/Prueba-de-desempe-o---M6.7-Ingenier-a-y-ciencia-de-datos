# 🏪 DataMart S.A.S. — End-to-End ETL Pipeline

> **An automated, fully containerized Data Engineering pipeline** that ingests heterogeneous retail data sources, applies business-grade data quality rules, and loads a clean Star Schema into a PostgreSQL analytical repository — all orchestrated by Apache Airflow running inside Docker.

---

## 📋 Table of Contents

1. [Business Context](#-business-context)
2. [Architecture Overview](#-architecture-overview)
3. [Technology Stack](#-technology-stack)
4. [Project Structure](#-project-structure)
5. [Data Sources & Data Quality](#-data-sources--data-quality)
6. [Data Model — Star Schema](#-data-model--star-schema)
7. [ETL Pipeline — DAG Design](#-etl-pipeline--dag-design)
8. [Data Science & Business Rules Applied](#-data-science--business-rules-applied)
9. [Product Category API (FastAPI Microservice)](#-product-category-api-fastapi-microservice)
10. [Setup & Execution Instructions](#-setup--execution-instructions)
11. [Airflow Connections & Variables](#-airflow-connections--variables)
12. [Business SQL Validation Queries](#-business-sql-validation-queries)
13. [Docker Services Reference](#-docker-services-reference)
14. [Technical Decisions & Ambiguous Cases](#-technical-decisions--ambiguous-cases)
15. [Pipeline Idempotency](#-pipeline-idempotency)
16. [Demo Video](#-demo-video)
17. [Troubleshooting](#-troubleshooting)

---

## 🏢 Business Context

**DataMart S.A.S.** is a Colombian e-commerce company founded in 2018 that operates in three countries — Colombia, Mexico, and Peru — and sells through two main channels: its online store and allied retail distributors. Its catalog has more than 3,000 active references distributed across five categories: **Electronics, Home, Clothing, Sports, and Stationery**.

During 2023, the company experienced **40% growth in transactions** compared to the previous year. However, this growth brought a critical problem that today paralyzes the business intelligence team:

- Sales data is scattered across **flat files generated daily** on the production server.
- The product catalog is maintained in a **legacy system without analytical structure**.
- Return and cancellation data is **mixed with normal sales** with no separation.

### Business Pain Points

| Team | Problem |
|---|---|
| **Finance** | Cannot close monthly reports without 3–5 days of manual consolidation |
| **Product** | Does not know which references are generating losses due to high return rates |
| **Management** | Cannot compare performance between countries — currencies and date formats differ per source |

### Business Problems Solved by This Pipeline

| Business Question | Answered By |
|---|---|
| What is the monthly net revenue trend? | `fact_daily_product_revenue` aggregated by month |
| Which product categories generate the most gross revenue? | JOIN between `fact_daily_product_revenue` and `dim_products` |
| What are the Top 10 products by net revenue? | Ranked query on `fact_daily_product_revenue` |
| Which products have the highest return rates? | Ratio of `return_amount / gross_revenue` per product |
| Which countries generate the most transactions? | `fact_sales` grouped by `country` |
| How do identified vs. anonymous customers compare? | `customer_id = 'UNKNOWN'` segment filter on `fact_sales` |
| How many unique product codes exist? | COUNT on `dim_products` |
| Which products lack a consistent description? | Multi-description detection query on `dim_products` vs transactions |
| Concrete product team recommendation backed by data | High return-rate + high volume product identification |

### Why This Pipeline Matters

- **Revenue visibility**: By separating gross revenue from returns, finance teams can see both commercial performance and the cost of refunds simultaneously — eliminating the 3–5 day manual consolidation cycle.
- **Product intelligence**: The FastAPI microservice dynamically classifies products into categories, enabling market basket analysis and category-level P&L.
- **Auditability**: Every rejected record is stored with its rejection reason in `rejected_records`, creating a full audit trail that satisfies compliance requirements.
- **Scalability**: Orchestrated by Airflow and containerized via Docker — deployable in any environment (on-premise or cloud) without code changes.

---

## 🏗️ Architecture Overview

The system is fully containerized and consists of several interconnected components:

```mermaid
graph TD
    subgraph "Raw Data Layer"
        F1["data.csv (CSV - Latin1 encoded)"]
        F2["online_retail_II.xlsx (Excel)"]
    end

    subgraph "Docker Environment"
        API["product-api :8000 (FastAPI)"]
        WEB["airflow-webserver :8080"]
        SCH["airflow-scheduler"]
        PROC["airflow-dag-processor"]
        META["postgres:5432 (Airflow Metadata DB)"]
    end

    subgraph "Data Warehouse (PostgreSQL)"
        DW["PostgreSQL DW"]
        T1["dim_products"]
        T2["fact_sales"]
        T3["fact_returns"]
        T4["fact_daily_product_revenue"]
        T5["rejected_records"]
    end

    F1 -->|Extract| SCH
    F2 -->|Extract| SCH
    SCH -->|Transform + Validate| SCH
    SCH -->|Fetch categories batch| API
    API -->|categories JSON| SCH
    SCH -->|COPY FROM STDIN bulk| DW
    WEB -->|Metadata R/W| META
    SCH -->|Metadata R/W| META
    PROC -->|Parse DAG files| SCH
    DW --> T1
    DW --> T2
    DW --> T3
    DW --> T4
    DW --> T5
```

### Key Design Principles

- **Single-command startup**: `docker-compose up -d --build` brings everything up.
- **Zero manual configuration**: All Airflow Connections and Variables are auto-injected via environment variables at startup.
- **Separation of concerns**: Airflow metadata DB is completely separate from the analytical DW.
- **Fault-tolerant API integration**: If the Product API is unavailable, the ETL falls back to `"General"` category and continues without failing.
- **Idempotent pipeline**: Running the DAG N times with the same source files always produces the same result in the DW.

---

## 🛠️ Technology Stack

| Component | Technology | Version | Purpose |
|---|---|---|---|
| Orchestration | Apache Airflow | 3.2.2 | DAG scheduling and task execution |
| Containerization | Docker + Docker Compose | 3.8 | Full environment isolation |
| Analytical DB | PostgreSQL | 15 | Data Warehouse (Star Schema) |
| Metadata DB | PostgreSQL | 13 | Airflow internal state |
| Data Processing | Pandas | 2.0+ | ETL transformations |
| Product API | FastAPI + Uvicorn | latest | HTTP microservice for category inference |
| Bulk Loading | psycopg2 COPY FROM STDIN | — | High-performance data ingestion |
| Language | Python | 3.10 | All DAG and API logic |
| Inter-task staging | Parquet (pyarrow) | — | File-based staging between DAG tasks — avoids XCom size limits |

---

## 📁 Project Structure

```text
.
├── api/                            # FastAPI microservice (optional plus)
│   ├── Dockerfile                  # API container image
│   ├── main.py                     # Category inference endpoint
│   └── requirements.txt            # API Python dependencies
│
├── dags/
│   └── etl_datamart_dag.py         # Main Airflow DAG — 5 separate tasks
│
├── data/
│   └── raw/                        # Place your raw files here
│       ├── data.csv                # Source 1: Daily CSV (Online Retail I)
│       └── online_retail_II.xlsx   # Source 2: Historical Excel (Online Retail II)
│
├── docs/
│   ├── decisiones_tecnicas.md      # Full technical decisions document
│   └── airflow_pipeline_demo.webp  # Demo video of the pipeline running
│
├── sql/
│   ├── create_tables.sql           # DDL — Data Warehouse schema
│   └── consultas_negocio.sql       # Business validation queries (Q1–Q8)
│
├── .env                            # Local environment variables (NOT committed)
├── .env.example                    # Environment variable template
├── .gitignore                      # Excludes .env, data files, __pycache__
├── docker-compose.yml              # All Docker services definition
├── Dockerfile                      # Custom Airflow image
├── requirements.txt                # Airflow Python dependencies
└── simple_auth_manager_passwords.json  # Airflow admin credentials file
```

---

## 📊 Data Sources & Data Quality

### Source 1 — Daily Transactions CSV (`data.csv`)

- **Origin**: [Kaggle — ecommerce-data by carrie1](https://www.kaggle.com/datasets/carrie1/ecommerce-data)
- **Format**: CSV, Latin-1 encoding
- **Size**: ~540,000 rows
- **Business meaning**: Represents the daily operational dump of orders from the online store system.
- **Key challenges**: Special characters in product names (requires Latin-1), transactions with negative quantities (returns), records without customer ID.

### Source 2 — Extended Historical Transactions (`online_retail_II.xlsx`)

- **Origin**: [Kaggle — online-retail-transaction-dataset](https://www.kaggle.com/datasets/thedevastator/online-retail-transaction-dataset)
- **Format**: Excel (.xlsx)
- **Size**: ~1,067,000 rows
- **Business meaning**: Represents two additional years of historical transactions from the same business type. Used as the historical backfill before the daily pipeline goes live.
- **Key challenges**: Column names differ from Source 1, date format variations, overlapping date ranges with Source 1.

### Source 3 — Product Category API (Optional Plus, Implemented)

An internal FastAPI microservice (`product-api`) running as a Docker container that infers product categories from product descriptions using keyword matching. Integrated into the pipeline as the enrichment step in `transform_and_validate`.

### Raw Schema (Unified After Normalization)

| Column | Type | Description |
|---|---|---|
| `invoice_no` | String | Invoice number. Starts with `C` = cancellation/return |
| `stock_code` | String | Product code |
| `description` | String | Product name |
| `quantity` | Integer | Units sold (negative = return) |
| `invoice_date` | Datetime | Date and time of transaction (standardized to UTC) |
| `unit_price` | Float | Unit price in GBP |
| `customer_id` | Float | Customer identifier (nullable — ~25% missing) |
| `country` | String | Country of the customer |
| `source` | String | Origin file (`data.csv` or `online_retail_II.xlsx`) |

### Data Quality Issues Identified & Handled

| Issue | Frequency | Business Rule Applied | Decision |
|---|---|---|---|
| Missing `customer_id` | ~25% of rows | No official rule → decision required | Assign `'UNKNOWN'` — preserves revenue completeness |
| `unit_price <= 0` on a sale (`qty > 0`) | Small fraction | Price cannot be zero/negative | **Reject** → `rejected_records` with reason |
| Duplicate rows (cross-file date overlap) | Between-file | No explicit rule → decision required | Drop on composite key of 5 columns |
| Inconsistent `stock_code` casing/spaces | Common | Normalize before catalog lookup | UPPER + strip spaces |
| Inconsistent product descriptions | Very common | No official rule → decision required | First non-null occurrence, UPPERCASE |
| Mixed timezones in `invoice_date` | Always | Must standardize to UTC | Localize to UTC after stripping tz info |
| Negative quantity rows | By design | Qty <= 0 = return/adjustment | Separate into `fact_returns` |

### Rejection Log

Every rejected record is stored in `rejected_records` with:
- `source_file`: Which file the record came from
- `rejection_reason`: Human-readable reason (e.g., `"Unit price <= 0 on a valid sale"`)
- `original_data`: Full JSON serialization of the raw row for traceability
- `created_at`: Timestamp of rejection

---

## 🗄️ Data Model — Star Schema

The analytical repository follows a **Star Schema** design optimized for OLAP queries and aggregation performance.

```mermaid
erDiagram
    dim_products {
        varchar product_code PK
        varchar description
        varchar category
    }

    fact_sales {
        serial id PK
        varchar invoice_no
        varchar product_code FK
        varchar customer_id
        timestamp sale_date
        int quantity
        numeric unit_price
        varchar country
        numeric gross_revenue
    }

    fact_returns {
        serial id PK
        varchar invoice_no
        varchar product_code FK
        varchar customer_id
        timestamp return_date
        int quantity
        numeric unit_price
        varchar country
        numeric return_amount
    }

    fact_daily_product_revenue {
        serial id PK
        date sale_date
        varchar product_code FK
        numeric gross_revenue
        numeric return_amount
        numeric net_revenue
    }

    rejected_records {
        serial id PK
        varchar source_file
        varchar rejection_reason
        text original_data
        timestamp created_at
    }

    dim_products ||--o{ fact_sales : "product_code"
    dim_products ||--o{ fact_returns : "product_code"
    dim_products ||--o{ fact_daily_product_revenue : "product_code"
```

### Table Definitions

#### `dim_products` — Product Dimension
Central dimension table. One row per unique `product_code`. The `category` column is enriched at runtime by the Product API.

#### `fact_sales` — Sales Fact Table
Transactional-level table for valid sales only (`quantity > 0` AND `unit_price > 0`). Contains `gross_revenue = quantity × unit_price`.

#### `fact_returns` — Returns Fact Table
Explicitly separated from sales. Contains `return_amount = abs(quantity) × unit_price`. Separation avoids signed-quantity ambiguity in aggregations.

#### `fact_daily_product_revenue` — Aggregated Revenue Fact
Pre-aggregated by `(sale_date, product_code)`. Contains `gross_revenue`, `return_amount`, and `net_revenue = gross_revenue - return_amount`. Has `UNIQUE(sale_date, product_code)` constraint.

#### `rejected_records` — Audit / Rejection Log
Audit table. Stores every record that failed quality validation. Never used for business metrics — exists for data quality traceability and potential data recovery.

---

## ⚙️ ETL Pipeline — DAG Design

The DAG `etl_datamart_daily` is scheduled `@daily` and consists of **5 tasks with explicit dependencies**:

```mermaid
graph LR
    A["1. initialize_tables"] --> B["2. extract_csv"]
    A --> C["3. extract_xlsx"]
    B --> D["4. transform_and_validate"]
    C --> D
    D --> E["5. load_to_datawarehouse"]
```

The two extraction tasks (`extract_csv` and `extract_xlsx`) run **in parallel** after initialization, then merge into the single transformation task.

### Task Descriptions

| # | Task ID | Stage | Description |
|---|---|---|---|
| 1 | `initialize_tables` | DDL | Executes `create_tables.sql` against the **remote** DW — `CREATE TABLE IF NOT EXISTS`. Runs automatically on every DAG trigger, guaranteeing tables exist before any data load. Since the DW is an external remote PostgreSQL service (not a local container), table creation is handled here rather than in `docker-compose.yml`. |
| 2 | `extract_csv` | Extract | Reads `data.csv` (Latin-1); normalizes column names and types; writes Parquet to `/opt/airflow/data/tmp/` |
| 3 | `extract_xlsx` | Extract | Reads `online_retail_II.xlsx`; normalizes column names and types; writes Parquet to `/opt/airflow/data/tmp/` |
| 4 | `transform_and_validate` | Transform | Loads both Parquet files; applies all 10 transformation steps; writes 5 output Parquet files to staging |
| 5 | `load_to_datawarehouse` | Load | Reads staging Parquet files; TRUNCATE + bulk COPY into all 5 DW tables |

### Inter-task Data Passing (Parquet File Staging)

Tasks communicate via **Parquet files** written to a shared volume (`/opt/airflow/data/tmp/`). Only the **file paths** (small strings) are passed via Airflow XCom — the actual DataFrames never go through the metadata DB.

This design avoids the Airflow XCom size limit (~1 MB), which would be exceeded by the 1M+ row datasets (~100 MB when serialized as JSON).

```
extract_csv   → extracted_csv.parquet  ┐
                                        ├→ transform_and_validate
extract_xlsx  → extracted_xlsx.parquet ┘

transform_and_validate →
  dim_products.parquet
  fact_sales.parquet
  fact_returns.parquet
  fact_daily_revenue.parquet
  rejected.parquet
    → load_to_datawarehouse
```

### Bulk Loading with `COPY FROM STDIN`

Standard `pandas.to_sql()` uses row-by-row `INSERT` — extremely slow for 1M+ rows. The pipeline overrides this with PostgreSQL's native bulk loader:

```python
def psql_insert_copy(table, conn, keys, data_iter):
    dbapi_conn = conn.connection
    with dbapi_conn.cursor() as cur:
        s_buf = StringIO()
        writer = csv.writer(s_buf)
        writer.writerows(data_iter)
        s_buf.seek(0)
        columns = ', '.join('"{}"'.format(k) for k in keys)
        sql = 'COPY {} ({}) FROM STDIN WITH CSV'.format(table_name, columns)
        cur.copy_expert(sql=sql, file=s_buf)
```

This achieves **10–50x faster load times** compared to standard INSERT.

### DAG Configuration

| Parameter | Value | Purpose |
|---|---|---|
| `schedule` | `@daily` | Runs once per day |
| `catchup` | `False` | Does not backfill missed runs |
| `retries` | `2` | Automatic retry on task failure |
| `retry_delay` | `2 minutes` | Wait before retry |
| `depends_on_past` | `False` | Each run is independent |

---

## 🔬 Data Science & Business Rules Applied

### Revenue Calculation

| Metric | Formula | Stored In |
|---|---|---|
| Gross Revenue | `quantity × unit_price` (sales only) | `fact_sales.gross_revenue`, `fact_daily_product_revenue.gross_revenue` |
| Return Amount | `abs(quantity) × unit_price` (returns only) | `fact_returns.return_amount`, `fact_daily_product_revenue.return_amount` |
| Net Revenue | `gross_revenue − return_amount` per product per day | `fact_daily_product_revenue.net_revenue` |

### Segmentation Logic

```
ALL ROWS
├── quantity > 0 AND unit_price > 0  →  fact_sales    (valid sale)
├── quantity <= 0                    →  fact_returns   (return/adjustment)
└── quantity > 0 AND unit_price <= 0 →  rejected_records  (data error)
```

### Why Separate `fact_sales` and `fact_returns`?

Mixing signed quantities in a single table:
- Makes `SUM(quantity)` inadvertently net out sales and returns
- Forces analysts to remember sign-filtering in every query (error-prone)
- Breaks intuitive aggregations (e.g., `AVG(unit_price)` would include negative-qty prices)

Separate tables enforce **explicit business intent** for each row.

### Null `customer_id` Treatment

~25% of records have null `customer_id`. Decision: assign `'UNKNOWN'`.

- These are **real financial transactions** — excluding them would undercount revenue
- The `'UNKNOWN'` segment is **analytically valuable**: anonymous purchase patterns vs. identified customers
- Business Q5 (identified vs. anonymous customer behavior) specifically analyzes this segment

---

## 🤖 Product Category API (FastAPI Microservice)

An internal FastAPI service (`product-api`) runs as a Docker container and infers product categories from descriptions via keyword matching.

### Endpoint

```http
POST http://product-api:8000/categories/batch
Content-Type: application/json

[
  {"stock_code": "85123A", "description": "WHITE HANGING HEART T-LIGHT HOLDER"},
  {"stock_code": "71053",  "description": "WHITE METAL LANTERN"}
]
```

### Response

```json
[
  {"stock_code": "85123A", "category": "Home"},
  {"stock_code": "71053",  "category": "Home"}
]
```

### Fault Tolerance

If the API is unavailable, the ETL falls back gracefully:

```python
try:
    response = requests.post(PRODUCT_API_URL, json=payload, timeout=30)
    response.raise_for_status()
    ...
except Exception as e:
    print(f"WARNING: API failed — using default category '{DEFAULT_CATEGORY}'. Error: {e}")
    dim_products['category'] = DEFAULT_CATEGORY
```

The pipeline **never fails** due to an unavailable enrichment service.

---

## 🚀 Setup & Execution Instructions

> **Estimated time from zero to running pipeline: < 10 minutes**

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (v20+, includes Docker Compose)
- Git
- A SQL client — optional, e.g., [DBeaver](https://dbeaver.io/)

### Step 1: Clone the Repository

```bash
git clone <repository-url>
cd Prueba-de-desempe-o---M6.7-Ingenier-a-y-ciencia-de-datos/
```

### Step 2: Place Raw Data Files

Place the source files in `data/raw/`:

```
data/raw/data.csv                 ← From Kaggle: carrie1/ecommerce-data
data/raw/online_retail_II.xlsx    ← From Kaggle: thedevastator/online-retail-transaction-dataset
```

### Step 3: Configure Environment Variables

```bash
cp .env.example .env
```

Edit `.env` with your Data Warehouse credentials:

```env
# Remote PostgreSQL Data Warehouse connection
# URL-encode special characters in password: * -> %2A, @ -> %40, # -> %23
AIRFLOW_CONN_DW_POSTGRES=postgresql+psycopg2://user:password@host:port/dbname

# Airflow admin credentials
_AIRFLOW_WWW_USER_USERNAME=admin
_AIRFLOW_WWW_USER_PASSWORD=admin
```

> [!WARNING]
> If your password contains special characters like `*`, `@`, or `#`, you MUST URL-encode them.
> Example: `p@ss*word` → `p%40ss%2Aword`

### Step 4: Launch All Docker Services

```bash
docker-compose up -d --build
```

This single command builds and starts:

| Order | Service | Action |
|---|---|---|
| 1 | `postgres` | Starts Airflow metadata DB |
| 2 | `airflow-init` | Runs DB migrations + creates admin user |
| 3 | `airflow-webserver` | Starts Airflow UI at port 8080 |
| 4 | `airflow-scheduler` | Starts task executor |
| 5 | `airflow-dag-processor` | Starts DAG file parser (Airflow 3.x) |
| 6 | `product-api` | Starts FastAPI category service at port 8000 |

Wait ~2 minutes, then verify all services are healthy:

```bash
docker-compose ps
# All services should show 'healthy' or 'running'
```

### Step 5: Access the Airflow UI

Open: **http://localhost:8080**

- **Username**: `admin`
- **Password**: `admin`

### Step 6: Verify Connections & Variables

Navigate to **Admin → Connections** and confirm `DW_POSTGRES` exists with the correct host/port.

Navigate to **Admin → Variables** and confirm:

| Variable | Expected Value |
|---|---|
| `RAW_DATA_PATH` | `/opt/airflow/data/raw/` |
| `TARGET_SCHEMA` | `public` |

> [!NOTE]
> These are injected **automatically** at container startup via `AIRFLOW_CONN_*` and `AIRFLOW_VAR_*` env vars in `docker-compose.yml`. No manual UI configuration needed.

### Step 7: Trigger the ETL Pipeline

1. In Airflow UI → **DAGs** section
2. Find `etl_datamart_daily`
3. **Unpause** the DAG (toggle switch on the left)
4. Click **▶ Trigger DAG** under Actions
5. Click the run to monitor task execution in real time

You will see 5 tasks execute:
```
initialize_tables → extract_csv ┐
                                 ├→ transform_and_validate → load_to_datawarehouse
                  → extract_xlsx ┘
```

### Step 8: Verify Data in the Data Warehouse

Once all tasks are green, connect to your PostgreSQL DW and run:

```sql
-- Sanity checks
SELECT COUNT(*) FROM dim_products;                 -- Unique products
SELECT COUNT(*) FROM fact_sales;                   -- Sales records
SELECT COUNT(*) FROM fact_returns;                 -- Return records
SELECT COUNT(*) FROM fact_daily_product_revenue;   -- Aggregated daily rows
SELECT COUNT(*) FROM rejected_records;             -- Rejected records (audit)

-- Integrity check: should return 0
SELECT COUNT(*) FROM fact_daily_product_revenue
WHERE ABS(net_revenue - (gross_revenue - return_amount)) > 0.01;
```

---

## 🔗 Airflow Connections & Variables

All configuration is auto-injected at container startup. **No manual setup required.**

### Connections

| Connection ID | Type | How Configured | Purpose |
|---|---|---|---|
| `DW_POSTGRES` | PostgreSQL | `AIRFLOW_CONN_DW_POSTGRES` in `.env` | Target Data Warehouse |

### Variables

| Variable Key | Default Value | How Configured | Purpose |
|---|---|---|---|
| `RAW_DATA_PATH` | `/opt/airflow/data/raw/` | `AIRFLOW_VAR_RAW_DATA_PATH` in `docker-compose.yml` | Path to raw data files inside container |
| `TARGET_SCHEMA` | `public` | `AIRFLOW_VAR_TARGET_SCHEMA` in `docker-compose.yml` | PostgreSQL schema for DW tables |

Configuration in `docker-compose.yml`:
```yaml
AIRFLOW_CONN_DW_POSTGRES: ${AIRFLOW_CONN_DW_POSTGRES}   # From .env
AIRFLOW_VAR_RAW_DATA_PATH: '/opt/airflow/data/raw/'
AIRFLOW_VAR_TARGET_SCHEMA: 'public'
```

---

## 📈 Business SQL Validation Queries

All queries are in [`sql/consultas_negocio.sql`](sql/consultas_negocio.sql). These directly answer the 7 business questions from the assignment.

### Q1: Monthly Net Revenue Trend

```sql
SELECT
    DATE_TRUNC('month', sale_date)::DATE   AS month,
    SUM(gross_revenue)                      AS gross_revenue,
    SUM(return_amount)                      AS total_returns,
    SUM(net_revenue)                        AS net_revenue
FROM fact_daily_product_revenue
GROUP BY 1
ORDER BY 1;
```

### Q2: Categories by Gross Revenue & Return Rate

```sql
WITH revenue_by_category AS (
    SELECT dp.category,
           SUM(f.gross_revenue) AS total_gross,
           SUM(f.return_amount) AS total_returns
    FROM fact_daily_product_revenue f
    JOIN dim_products dp ON f.product_code = dp.product_code
    GROUP BY dp.category
)
SELECT category,
       ROUND(total_gross,   2) AS gross_revenue,
       ROUND(total_returns, 2) AS total_returns,
       ROUND((total_returns / NULLIF(total_gross, 0)) * 100, 2) AS return_rate_pct
FROM revenue_by_category
ORDER BY total_gross DESC;
```

### Q3: Top 10 by Net Revenue + Top 10 by Return Rate

```sql
-- Top 10 by net revenue
SELECT dp.product_code, dp.description, dp.category,
       ROUND(SUM(f.net_revenue), 2) AS net_revenue
FROM fact_daily_product_revenue f
JOIN dim_products dp ON f.product_code = dp.product_code
GROUP BY 1, 2, 3
ORDER BY net_revenue DESC LIMIT 10;

-- Top 10 by return rate (min threshold for statistical significance)
SELECT product_code, description,
       ROUND((SUM(return_amount)/NULLIF(SUM(gross_revenue),0))*100, 2) AS return_rate_pct
FROM fact_daily_product_revenue f
JOIN dim_products dp USING (product_code)
GROUP BY 1, 2
HAVING SUM(gross_revenue) > 1000
ORDER BY return_rate_pct DESC LIMIT 10;
```

### Q4: Countries by Transactions & Average Ticket

```sql
SELECT country,
       COUNT(DISTINCT invoice_no)                                             AS transactions,
       ROUND(SUM(gross_revenue) / NULLIF(COUNT(DISTINCT invoice_no), 0), 2)  AS avg_ticket
FROM fact_sales
GROUP BY country
ORDER BY transactions DESC;
```

### Q5: Identified vs. Anonymous Customers

```sql
SELECT
    CASE WHEN customer_id = 'UNKNOWN' THEN 'Anonymous' ELSE 'Identified' END AS type,
    COUNT(DISTINCT invoice_no)                                                AS transactions,
    ROUND(SUM(gross_revenue), 2)                                              AS gross_revenue,
    ROUND(SUM(gross_revenue)/NULLIF(COUNT(DISTINCT invoice_no),0), 2)        AS avg_ticket
FROM fact_sales
GROUP BY 1;
```

### Q6: Products Without Consistent Description & Total Unique Codes

```sql
-- Products appearing with multiple descriptions
SELECT product_code, COUNT(DISTINCT description) AS description_variants
FROM (
    SELECT fs.product_code, dp.description FROM fact_sales fs JOIN dim_products dp USING (product_code)
    UNION ALL
    SELECT fr.product_code, dp.description FROM fact_returns fr JOIN dim_products dp USING (product_code)
) t
GROUP BY product_code HAVING COUNT(DISTINCT description) > 1
ORDER BY description_variants DESC;

-- Total unique product codes + categorization summary
SELECT COUNT(DISTINCT product_code)                            AS total_unique_codes,
       COUNT(CASE WHEN category = 'General' THEN 1 END)        AS uncategorized,
       COUNT(CASE WHEN category != 'General' THEN 1 END)       AS categorized
FROM dim_products;
```

### Q7: Data-Backed Product Team Recommendation

```sql
-- Products with >20% return rate AND significant absolute return value
-- These are the candidates for quality review, packaging improvement, or listing update
SELECT dp.product_code, dp.description, dp.category,
       ROUND(SUM(f.gross_revenue), 2)  AS gross_revenue_gbp,
       ROUND(SUM(f.return_amount), 2)  AS returns_gbp,
       ROUND(SUM(f.net_revenue),   2)  AS net_revenue_gbp,
       ROUND((SUM(f.return_amount)/NULLIF(SUM(f.gross_revenue),0))*100, 2) AS return_rate_pct
FROM fact_daily_product_revenue f
JOIN dim_products dp USING (product_code)
GROUP BY dp.product_code, dp.description, dp.category
HAVING (SUM(f.return_amount)/NULLIF(SUM(f.gross_revenue),0)) > 0.20
   AND SUM(f.return_amount) > 1000
ORDER BY returns_gbp DESC LIMIT 15;

-- Overall return rate (supporting context for recommendation)
SELECT ROUND(SUM(gross_revenue), 2) AS total_gross,
       ROUND(SUM(return_amount), 2) AS total_returns,
       ROUND((SUM(return_amount)/NULLIF(SUM(gross_revenue),0))*100, 2) AS overall_return_rate_pct
FROM fact_daily_product_revenue;
```

> **Recommendation interpretation**: Any product appearing in the Q7 query should be flagged to the product team for review. Products with a return rate above 20% and more than £1,000 in absolute returns represent the clearest candidates for a root-cause analysis — whether that is product quality, misleading description, packaging issues, or incorrect size/specification on the listing.

---

## 🐳 Docker Services Reference

| Service | Image | Port | Role |
|---|---|---|---|
| `postgres` | `postgres:13` | 5432 (internal) | Airflow metadata database |
| `airflow-init` | Custom (Dockerfile) | — | One-time: DB migrations + admin user creation |
| `airflow-webserver` | Custom | 8080 | Airflow UI + REST API server |
| `airflow-scheduler` | Custom | — | Task scheduling and execution |
| `airflow-dag-processor` | Custom | — | DAG file parsing (required by Airflow 3.x) |
| `product-api` | Custom (api/Dockerfile) | 8000 | FastAPI category inference microservice |

### Useful Commands

```bash
# View all service logs
docker-compose logs -f

# View logs for a specific service
docker-compose logs -f airflow-scheduler

# Check service health
docker-compose ps

# Restart a specific service
docker-compose restart airflow-scheduler

# Stop and remove everything (full reset)
docker-compose down -v

# Rebuild and restart
docker-compose up -d --build

# Shell into the scheduler container for debugging
docker-compose exec airflow-scheduler bash
```

---

## 🧠 Technical Decisions & Ambiguous Cases

### Decision 1: Null `customer_id` → `'UNKNOWN'`

**Problem**: ~25% of rows have no customer identifier. The business has no official rule for this case.

**Decision**: Assign the sentinel value `'UNKNOWN'` and include the transactions in the analysis.

**Rationale**: These rows represent real financial transactions. Excluding them would undercount gross revenue and distort trend analysis. The `'UNKNOWN'` segment is itself analytically interesting — Q5 specifically analyzes anonymous vs. identified purchasing behavior. Downstream SQL queries can always filter `WHERE customer_id != 'UNKNOWN'` if a registered-only analysis is needed.

**Impact documented**: Including anonymous transactions increases total gross revenue. The Q5 query quantifies the exact contribution of this segment.

---

### Decision 2: Cross-Dataset Deduplication Strategy

**Problem**: `data.csv` and `online_retail_II.xlsx` overlap in their date ranges, meaning the same transaction can appear in both files. Neither source has explicit priority.

**Decision**: Drop exact duplicates using the composite key `['invoice_no', 'stock_code', 'quantity', 'invoice_date', 'customer_id']`.

**Rationale**: Using all five operational columns ensures that:
- Legitimate multi-line items on the same invoice (same product, different quantities) are preserved.
- True copy-paste duplicates from the overlapping import window are removed.
- No single source is given arbitrary priority — both are treated equally.

---

### Decision 3: Canonical Product Description

**Problem**: The same `stock_code` appears with different descriptions across records (`CANDLE HOLDER WHITE`, `Candle Holder White`, `candle holder white`).

**Decision**: Keep the **first non-null description** encountered after normalizing to UPPERCASE with whitespace stripped.

**Rationale**: Computing the statistical mode (most frequent name) would require a full aggregation pass over 1M+ rows, adding significant latency. The first-occurrence heuristic is:
- Fast and deterministic (same input = same canonical name every time)
- Effective for 99%+ of products
- Transparent — the rule is explicit in the code and easy to change

---

### Decision 4: Returns Separated from Sales

**Problem**: Negative quantities in the source data indicate returns. Should they be stored in the same table as sales?

**Decision**: Separate fact tables — `fact_sales` (qty > 0) and `fact_returns` (qty <= 0).

**Rationale**: Mixing signed quantities in one table makes SUM aggregations ambiguous, forces sign-filtering in every analytical query, and violates the principle of **explicit business intent per row**. The pre-aggregated `fact_daily_product_revenue` table then combines both to deliver net revenue directly without error-prone post-hoc subtraction.

---

### Decision 5: Idempotency via TRUNCATE + Reload

**Problem**: What happens if the pipeline runs twice on the same day with the same source files?

**Decision**: `TRUNCATE TABLE … CASCADE` all fact/dimension tables before each load, then reload everything.

**Rationale**: The source files (`data.csv`, `online_retail_II.xlsx`) are static historical snapshots — not incremental daily feeds. Re-processing the full history on each run and replacing all data guarantees identical results every time. In a production system with truly incremental daily files, the strategy would shift to date-partitioned `DELETE + INSERT` or `ON CONFLICT DO UPDATE` (UPSERT) keyed on `(sale_date, product_code)`.

---

### Decision 6: Airflow 3.x Architecture

**Problem**: Airflow 3.2.2 changed its internal architecture significantly compared to 2.x.

**Changes required**:
- `airflow-webserver` runs as `api-server` daemon (not `webserver`)
- A dedicated `airflow-dag-processor` container is required to parse DAG files
- `SimpleAuthManager` handles authentication via `simple_auth_manager_passwords.json`
- JWT secret configured via `AIRFLOW__API_AUTH__JWT_SECRET`

---

## 🔄 Pipeline Idempotency

The pipeline is **fully idempotent** — running it N times with the same input always produces identical DW state.

**Mechanism**: Before each load, `load_to_datawarehouse` truncates all tables in FK-safe order:

```sql
TRUNCATE TABLE fact_daily_product_revenue CASCADE;
TRUNCATE TABLE fact_returns CASCADE;
TRUNCATE TABLE fact_sales CASCADE;
TRUNCATE TABLE rejected_records CASCADE;
TRUNCATE TABLE dim_products CASCADE;
```

Then fresh data is bulk-inserted. The `UNIQUE(sale_date, product_code)` constraint on `fact_daily_product_revenue` provides an additional integrity guarantee against aggregation duplicates.

---

## 🎬 Demo Video

The following recording shows the pipeline running end-to-end:
- Docker services starting and health checks passing
- Airflow UI at http://localhost:8080 with admin login
- DAG `etl_datamart_daily` unpaused and triggered manually
- All 5 tasks executing in the correct dependency order:
  `initialize_tables` → `extract_csv` + `extract_xlsx` (parallel) → `transform_and_validate` → `load_to_datawarehouse`
- All tasks completing with **success** status (green)
- Data verification: 1,007,762 sales rows, 22,382 returns, 539,695 aggregated revenue rows loaded into the Data Warehouse

**Demo recording**: [`docs/airflow_pipeline_demo.webp`](docs/airflow_pipeline_demo.webp)

---

## 🔧 Troubleshooting

### Services not starting / unhealthy

```bash
docker-compose logs airflow-init
docker-compose logs airflow-webserver
```

**Common cause**: `postgres` metadata DB not ready. Wait 60 seconds and re-check.

---

### `401 Unauthorized` on Airflow UI

**Cause**: `simple_auth_manager_passwords.json` is missing or malformed.

**Fix**: Verify the file exists at the project root with a valid password hash.

---

### `DW_POSTGRES` connection not found in Airflow

**Cause**: `.env` is missing or `AIRFLOW_CONN_DW_POSTGRES` is not set.

```bash
cat .env | grep AIRFLOW_CONN_DW_POSTGRES   # Check it exists
docker-compose up -d --build               # Re-inject env vars
```

---

### `extract_csv` or `extract_xlsx` task fails with file not found

**Cause**: Raw files are not in `data/raw/`.

**Fix**: Place `data.csv` and `online_retail_II.xlsx` in `data/raw/` and re-trigger the DAG.

---

### Slow DAG execution (expected)

Loading 1M+ rows takes 2–5 minutes even with `COPY FROM STDIN`. The Excel read (`pd.read_excel`) is the slowest step (~1–2 min). This is normal — no further optimization is needed for this data volume without dedicated OLAP infrastructure.

---

## 📄 License

This project is developed as part of a data engineering assessment for DataMart S.A.S. All rights reserved.
