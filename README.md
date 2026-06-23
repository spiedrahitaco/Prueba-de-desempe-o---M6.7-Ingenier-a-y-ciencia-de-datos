# DataMart S.A.S. ETL Pipeline

Welcome to the DataMart ETL Pipeline repository! This project implements a comprehensive Data Warehouse architecture and an automated ETL (Extract, Transform, Load) pipeline using **Apache Airflow**, **Docker**, **PostgreSQL**, and **FastAPI**.

## Architecture Overview

This project is fully containerized and consists of several interconnected components. We use a remote PostgreSQL database as the target Data Warehouse and local Docker containers for orchestration and metadata management.

```mermaid
graph TD
    subgraph Local Docker Environment
        A[Airflow Webserver / Scheduler]
        B[Airflow Metadata DB - Postgres]
        E[Product API - FastAPI]
    end
    
    subgraph External Systems
        C[(Remote Data Warehouse - Postgres 15.204.173.204:6432)]
    end
    
    D[Raw Data Files - CSV / Excel] -->|Extracted by| A
    A -->|Read/Write Metadata| B
    A -->|Fetch Product Categories| E
    A -->|Load Transformed Data| C
```

## Prerequisites

- **Docker** and **Docker Compose** must be installed.
- **Raw Data Files**: Ensure `data.csv` and `online_retail_II.xlsx` are placed in the `data/raw/` directory.

## Project Structure

```text
.
├── api/                   # FastAPI service for product category inference
├── dags/                  # Airflow DAGs (etl_datamart_dag.py)
├── data/
│   └── raw/               # Drop your CSV and Excel files here
├── docs/                  # Technical decisions documentation
├── sql/                   # DDL scripts and business queries
├── docker-compose.yml     # Docker services definition
├── Dockerfile             # Custom Airflow image build file
└── requirements.txt       # Python dependencies (Airflow environment)
```

## Setup & Execution Instructions

### Step 1: Environment Variables Setup

Copy the example environment file to create your local configuration:
```bash
cp .env.example .env
```
Ensure your credentials for the **Remote Data Warehouse (`15.204.173.204:6432`)** are correctly set inside `.env`.
> [!WARNING]
> If your password contains special characters (like `*`), make sure to URL-encode them (e.g., `%2A`) in the `AIRFLOW_CONN_DW_POSTGRES` connection string.

### Step 2: Launch Docker Services

From the root directory, start the containers in detached mode:
```bash
docker-compose up -d --build
```

This will spin up:
1. `postgres`: Local DB for Airflow metadata.
2. `airflow-init`: Initialization script for Airflow setup.
3. `airflow-webserver` & `airflow-scheduler`: Airflow UI and task orchestrator.
4. `product-api`: The new internal FastAPI service that infers categories based on product descriptions.

Wait a couple of minutes until all containers report as "healthy" (`docker-compose ps`).

### Step 3: Verify Connections in Airflow

1. Open your browser and navigate to **http://localhost:8080**.
2. Log in using the credentials configured in `.env` (default: `admin` / `admin`).
3. Navigate to **Admin -> Connections** and verify that `DW_POSTGRES` exists.
4. Navigate to **Admin -> Variables** and check that `RAW_DATA_PATH` is loaded.

### Step 4: Trigger the ETL Pipeline

1. In the Airflow UI (**DAGs** section), locate `etl_datamart_daily`.
2. Unpause the DAG by clicking the toggle switch on the left.
3. Click the **Play** (▶️) button under "Actions" and select **Trigger DAG**.
4. The task `process_and_load_data` will extract data, query the `product-api` for categories, transform everything, and load it into the remote Data Warehouse.

### Step 5: Data Verification

Once the pipeline completes successfully, connect to the remote PostgreSQL DB at `15.204.173.204:6432` using your preferred SQL client (e.g., DBeaver).
You can run the queries found in `sql/consultas_negocio.sql` to verify the insights generated in the fact and dimension tables.

## The FastAPI Product Service (New Feature)

We have extended the original architecture to include an internal Product API built with FastAPI. 
Instead of relying on a hardcoded "General" category or purely static logic inside the DAG, the ETL pipeline now batches product data and requests inferred categories dynamically from `http://product-api:8000/categories/batch`. This demonstrates microservice integration within the Airflow workflow.
