import os
import csv
import json
from io import StringIO
from datetime import datetime, timedelta
import pandas as pd
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import text

# ==========================================
# BUSINESS RULES CONSTANTS
# (Easily modifiable to change ETL behavior)
# ==========================================
PRODUCT_API_URL = "http://product-api:8000/categories/batch"
DEFAULT_CATEGORY = "General"
REJECTION_REASON_INVALID_PRICE = "Unit price <= 0 on a valid sale"
DEDUP_KEY_COLS = ['invoice_no', 'stock_code', 'quantity', 'invoice_date', 'customer_id']

# Temporary staging directory inside the Airflow container.
# Uses the shared volume so all tasks can access the same files.
TMP_DIR = "/opt/airflow/data/tmp/"

# ==========================================
# UTILITY FUNCTIONS
# ==========================================

def psql_insert_copy(table, conn, keys, data_iter):
    """
    High-performance bulk insert using PostgreSQL COPY FROM STDIN.
    10-50x faster than standard row-by-row INSERT for large datasets.
    """
    dbapi_conn = conn.connection
    with dbapi_conn.cursor() as cur:
        s_buf = StringIO()
        writer = csv.writer(s_buf)
        writer.writerows(data_iter)
        s_buf.seek(0)
        columns = ', '.join('"{}"'.format(k) for k in keys)
        table_name = '{}.{}'.format(table.schema, table.name) if table.schema else table.name
        sql = 'COPY {} ({}) FROM STDIN WITH CSV'.format(table_name, columns)
        cur.copy_expert(sql=sql, file=s_buf)


def _get_postgres_engine():
    hook = PostgresHook(postgres_conn_id='DW_POSTGRES')
    return hook.get_sqlalchemy_engine()


def _ensure_tmp_dir():
    """Creates the temporary staging directory if it doesn't exist."""
    os.makedirs(TMP_DIR, exist_ok=True)


# ==========================================
# DAG DEFAULT ARGUMENTS
# ==========================================
default_args = {
    'owner': 'datamart',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}


# ==========================================
# TASK FUNCTIONS
# ==========================================

def initialize_tables(**context):
    """
    TASK 1 - initialize_tables
    Creates all DW tables (IF NOT EXISTS) by executing the DDL script.
    Idempotent: safe to run on every DAG execution regardless of DW state.
    """
    print("[INITIALIZE] Creating DW tables if they do not exist...")
    hook = PostgresHook(postgres_conn_id='DW_POSTGRES')
    engine = hook.get_sqlalchemy_engine()
    sql_file_path = "/opt/airflow/sql/create_tables.sql"
    with open(sql_file_path, "r") as f:
        sql_content = f.read()
    statements = sql_content.split(";")
    with engine.begin() as conn:
        for stmt in statements:
            stmt_clean = stmt.strip()
            if stmt_clean:
                conn.execute(text(stmt_clean))
    _ensure_tmp_dir()
    print("[INITIALIZE] Tables initialized successfully in the Data Warehouse.")


def extract_csv(**context):
    """
    TASK 2 - extract_csv
    Extracts raw data from the daily CSV flat file (data.csv).
    Source: Kaggle 'ecommerce-data' dataset (Online Retail I).
    Encoding: Latin-1 (required due to special characters in product descriptions).

    Output: writes a normalized Parquet file to TMP_DIR for downstream tasks.
    Uses file-based staging instead of XCom to handle datasets >1M rows
    without hitting Airflow's XCom DB size limit (~1MB).
    """
    raw_data_path = Variable.get("RAW_DATA_PATH", "/opt/airflow/data/raw/")
    data_csv_path = os.path.join(raw_data_path, "data.csv")
    out_path = os.path.join(TMP_DIR, "extracted_csv.parquet")

    print(f"[EXTRACT CSV] Reading: {data_csv_path}")
    df = pd.read_csv(data_csv_path, encoding='latin1')

    # Normalize column names to unified schema
    df.columns = ['invoice_no', 'stock_code', 'description', 'quantity',
                  'invoice_date', 'unit_price', 'customer_id', 'country']
    df['source'] = 'data.csv'

    # Force explicit types to avoid pyarrow inference errors on mixed-type columns
    for col in ['invoice_no', 'stock_code', 'description', 'country']:
        df[col] = df[col].astype(str)
    df['quantity']   = pd.to_numeric(df['quantity'],   errors='coerce').astype('Int64')
    df['unit_price'] = pd.to_numeric(df['unit_price'], errors='coerce').astype(float)

    row_count = len(df)
    print(f"[EXTRACT CSV] Extracted {row_count:,} rows — writing to {out_path}")
    df.to_parquet(out_path, index=False)

    # Only push the file path via XCom (tiny payload, always safe)
    context['ti'].xcom_push(key='csv_path', value=out_path)
    return row_count


def extract_xlsx(**context):
    """
    TASK 3 - extract_xlsx
    Extracts raw data from the Excel historical file (online_retail_II.xlsx).
    Source: Kaggle 'online-retail-transaction-dataset' (Online Retail II).
    Contains 2 years of additional historical transactions.

    Output: writes a normalized Parquet file to TMP_DIR for downstream tasks.
    """
    raw_data_path = Variable.get("RAW_DATA_PATH", "/opt/airflow/data/raw/")
    data_xlsx_path = os.path.join(raw_data_path, "online_retail_II.xlsx")
    out_path = os.path.join(TMP_DIR, "extracted_xlsx.parquet")

    print(f"[EXTRACT XLSX] Reading: {data_xlsx_path}")
    df = pd.read_excel(data_xlsx_path)

    # Normalize column names to unified schema
    df.columns = ['invoice_no', 'stock_code', 'description', 'quantity',
                  'invoice_date', 'unit_price', 'customer_id', 'country']
    df['source'] = 'online_retail_II.xlsx'

    # Force explicit types to avoid pyarrow inference errors on mixed-type columns
    for col in ['invoice_no', 'stock_code', 'description', 'country']:
        df[col] = df[col].astype(str)
    df['quantity']   = pd.to_numeric(df['quantity'],   errors='coerce').astype('Int64')
    df['unit_price'] = pd.to_numeric(df['unit_price'], errors='coerce').astype(float)

    row_count = len(df)
    print(f"[EXTRACT XLSX] Extracted {row_count:,} rows — writing to {out_path}")
    df.to_parquet(out_path, index=False)

    context['ti'].xcom_push(key='xlsx_path', value=out_path)
    return row_count


def transform_and_validate(**context):
    """
    TASK 4 - transform_and_validate
    Applies all business rules and data quality transformations:
      1. Unify both source DataFrames from Parquet staging files
      2. Standardize dates to UTC
      3. Fill null customer_id with 'UNKNOWN' (documented decision)
      4. Normalize stock_code: UPPERCASE + strip spaces
      5. Deduplicate by composite key (handles cross-dataset overlap)
      6. Separate rejected records (unit_price <= 0 on sales)
      7. Separate sales (qty > 0) from returns (qty <= 0)
      8. Calculate gross_revenue and return_amount
      9. Enrich with product categories via FastAPI (with fallback)
     10. Aggregate daily revenue per product (gross, returns, net)

    Output: writes 5 Parquet files to TMP_DIR and pushes their paths via XCom.
    """
    import requests

    ti = context['ti']
    csv_path  = ti.xcom_pull(task_ids='extract_csv',  key='csv_path')
    xlsx_path = ti.xcom_pull(task_ids='extract_xlsx', key='xlsx_path')

    print("[TRANSFORM] Loading extracted data from staging files...")
    df_csv  = pd.read_parquet(csv_path)
    df_xlsx = pd.read_parquet(xlsx_path)

    # --- STEP 1: Unify sources ---
    df_all = pd.concat([df_csv, df_xlsx], ignore_index=True)
    print(f"[TRANSFORM] Combined dataset: {len(df_all):,} rows")

    # --- STEP 2: Standardize dates to UTC ---
    # Business rule: all date fields must be in UTC before loading to DW
    df_all['invoice_date'] = pd.to_datetime(df_all['invoice_date'], format='mixed').dt.tz_localize(None).dt.tz_localize('UTC')

    # --- STEP 3: Handle missing customer_id ---
    # Decision: preserve as 'UNKNOWN'. Anonymous transactions are real revenue.
    df_all['customer_id'] = df_all['customer_id'].fillna('UNKNOWN').astype(str)

    # --- STEP 4: Normalize product codes ---
    # Business rule: uppercase + no spaces before catalog lookup
    df_all['stock_code'] = df_all['stock_code'].astype(str).str.upper().str.replace(' ', '', regex=False)

    # --- STEP 5: Deduplicate ---
    # Decision: composite key handles cross-file overlaps without losing valid multi-item invoices
    before_dedup = len(df_all)
    df_all.drop_duplicates(subset=DEDUP_KEY_COLS, inplace=True)
    after_dedup = len(df_all)
    print(f"[TRANSFORM] Removed {before_dedup - after_dedup:,} duplicate rows")

    # --- STEP 6: Separate rejected records ---
    # Business rule: unit_price cannot be zero or negative on a valid sale
    mask_sales         = df_all['quantity'] > 0
    mask_invalid_price = df_all['unit_price'] <= 0
    mask_rejected      = mask_sales & mask_invalid_price

    df_rejected = df_all[mask_rejected].copy()
    if not df_rejected.empty:
        df_rejected['rejection_reason'] = REJECTION_REASON_INVALID_PRICE
        df_rejected['original_data'] = df_rejected.apply(lambda row: row.to_json(), axis=1)
        print(f"[TRANSFORM] Rejected {len(df_rejected):,} records (invalid price on sale)")

    df_valid = df_all[~mask_rejected].copy()

    # --- STEP 7: Separate sales from returns ---
    # Business rule: qty <= 0 = return/adjustment; must NOT be mixed with sales
    df_sales   = df_valid[df_valid['quantity'] > 0].copy()
    df_returns = df_valid[df_valid['quantity'] <= 0].copy()
    print(f"[TRANSFORM] Valid sales: {len(df_sales):,} | Returns: {len(df_returns):,}")

    # --- STEP 8: Compute revenue metrics ---
    df_sales['gross_revenue']    = df_sales['quantity'] * df_sales['unit_price']
    df_returns['return_amount']  = df_returns['quantity'].abs() * df_returns['unit_price']

    # --- STEP 9: Build product dimension with canonical description ---
    # Decision: use FIRST non-null occurrence (normalized to UPPERCASE) as canonical name
    df_valid['description'] = df_valid['description'].astype(str).str.upper().str.strip()
    dim_products = (
        df_valid[['stock_code', 'description']]
        .dropna()
        .drop_duplicates(subset=['stock_code'], keep='first')
        .copy()
    )

    # Enrich with product categories via internal FastAPI microservice
    print("[TRANSFORM] Fetching categories from Product API...")
    try:
        payload = dim_products[['stock_code', 'description']].to_dict(orient='records')
        response = requests.post(PRODUCT_API_URL, json=payload, timeout=30)
        response.raise_for_status()
        categories_df = pd.DataFrame(response.json())
        dim_products = pd.merge(dim_products, categories_df, on='stock_code', how='left')
        dim_products['category'] = dim_products['category'].fillna(DEFAULT_CATEGORY)
        print(f"[TRANSFORM] Categories assigned via API for {len(dim_products):,} products")
    except Exception as e:
        print(f"[TRANSFORM] WARNING: Product API unavailable — using default '{DEFAULT_CATEGORY}'. Error: {e}")
        dim_products['category'] = DEFAULT_CATEGORY

    dim_products.rename(columns={'stock_code': 'product_code'}, inplace=True)

    # --- STEP 10: Aggregate daily net revenue per product ---
    df_sales_daily = (
        df_sales.groupby([df_sales['invoice_date'].dt.date, 'stock_code'])['gross_revenue']
        .sum().reset_index()
        .rename(columns={'invoice_date': 'sale_date'})
    )
    df_returns_daily = (
        df_returns.groupby([df_returns['invoice_date'].dt.date, 'stock_code'])['return_amount']
        .sum().reset_index()
        .rename(columns={'invoice_date': 'sale_date'})
    )
    df_daily_revenue = (
        pd.merge(df_sales_daily, df_returns_daily, on=['sale_date', 'stock_code'], how='outer')
        .fillna(0)
    )
    df_daily_revenue['net_revenue'] = df_daily_revenue['gross_revenue'] - df_daily_revenue['return_amount']
    df_daily_revenue.rename(columns={'stock_code': 'product_code'}, inplace=True)
    print(f"[TRANSFORM] Daily revenue rows: {len(df_daily_revenue):,}")

    # Write all outputs to Parquet staging files
    paths = {
        'rejected':      os.path.join(TMP_DIR, "rejected.parquet"),
        'dim_products':  os.path.join(TMP_DIR, "dim_products.parquet"),
        'sales':         os.path.join(TMP_DIR, "fact_sales.parquet"),
        'returns':       os.path.join(TMP_DIR, "fact_returns.parquet"),
        'daily_revenue': os.path.join(TMP_DIR, "fact_daily_revenue.parquet"),
    }

    # Prepare columns for DW load
    sales_cols = ['invoice_no', 'stock_code', 'customer_id', 'invoice_date', 'quantity', 'unit_price', 'country', 'gross_revenue']
    returns_cols = ['invoice_no', 'stock_code', 'customer_id', 'invoice_date', 'quantity', 'unit_price', 'country', 'return_amount']

    if not df_rejected.empty:
        df_rejected[['source', 'rejection_reason', 'original_data']].rename(columns={'source': 'source_file'}).to_parquet(paths['rejected'], index=False)
    else:
        pd.DataFrame(columns=['source_file', 'rejection_reason', 'original_data']).to_parquet(paths['rejected'], index=False)

    dim_products.to_parquet(paths['dim_products'], index=False)

    df_sales[sales_cols].rename(columns={'invoice_date': 'sale_date', 'stock_code': 'product_code'}).to_parquet(paths['sales'], index=False)
    df_returns[returns_cols].rename(columns={'invoice_date': 'return_date', 'stock_code': 'product_code'}).to_parquet(paths['returns'], index=False)
    df_daily_revenue.to_parquet(paths['daily_revenue'], index=False)

    # Push only file paths via XCom (tiny payload)
    ti.xcom_push(key='staging_paths', value=paths)
    print("[TRANSFORM] All transformations complete. Staging files written.")


def load_to_datawarehouse(**context):
    """
    TASK 5 - load_to_datawarehouse
    Loads all transformed data into the PostgreSQL Data Warehouse.
    Strategy: TRUNCATE + bulk INSERT (COPY FROM STDIN) for full idempotency.
    Running this task N times with the same source data produces identical results.

    Load order (respects FK constraints):
      1. rejected_records (audit log — no FK)
      2. dim_products     (dimension — referenced by fact tables)
      3. fact_sales       (fact — references dim_products)
      4. fact_returns     (fact — references dim_products)
      5. fact_daily_product_revenue (aggregated fact — references dim_products)
    """
    ti = context['ti']
    paths = ti.xcom_pull(task_ids='transform_and_validate', key='staging_paths')

    print("[LOAD] Reading staging Parquet files...")
    df_rejected      = pd.read_parquet(paths['rejected'])
    dim_products     = pd.read_parquet(paths['dim_products'])
    df_sales         = pd.read_parquet(paths['sales'])
    df_returns       = pd.read_parquet(paths['returns'])
    df_daily_revenue = pd.read_parquet(paths['daily_revenue'])

    engine = _get_postgres_engine()

    with engine.begin() as conn:
        # --- Idempotency: TRUNCATE all tables before reload (FK-safe order) ---
        print("[LOAD] Truncating existing data for idempotent reload...")
        conn.execute(text("TRUNCATE TABLE fact_daily_product_revenue CASCADE"))
        conn.execute(text("TRUNCATE TABLE fact_returns CASCADE"))
        conn.execute(text("TRUNCATE TABLE fact_sales CASCADE"))
        conn.execute(text("TRUNCATE TABLE rejected_records CASCADE"))
        conn.execute(text("TRUNCATE TABLE dim_products CASCADE"))

        # 1. Rejected records (audit log)
        if not df_rejected.empty:
            df_rejected.to_sql('rejected_records', conn, if_exists='append', index=False, method=psql_insert_copy)
            print(f"[LOAD] Inserted {len(df_rejected):,} rejected records")

        # 2. Product dimension
        dim_products.to_sql('dim_products', conn, if_exists='append', index=False, method=psql_insert_copy)
        print(f"[LOAD] Inserted {len(dim_products):,} products into dim_products")

        # 3. Sales fact table
        df_sales.to_sql('fact_sales', conn, if_exists='append', index=False, method=psql_insert_copy)
        print(f"[LOAD] Inserted {len(df_sales):,} rows into fact_sales")

        # 4. Returns fact table
        df_returns.to_sql('fact_returns', conn, if_exists='append', index=False, method=psql_insert_copy)
        print(f"[LOAD] Inserted {len(df_returns):,} rows into fact_returns")

        # 5. Daily aggregated revenue fact table
        df_daily_revenue.to_sql('fact_daily_product_revenue', conn, if_exists='append', index=False, method=psql_insert_copy)
        print(f"[LOAD] Inserted {len(df_daily_revenue):,} rows into fact_daily_product_revenue")

    print("[LOAD] All data loaded successfully into the Data Warehouse.")


# ==========================================
# DAG DEFINITION
# ==========================================
with DAG(
    'etl_datamart_daily',
    default_args=default_args,
    description='Daily ETL pipeline for DataMart S.A.S. — Extract, Transform, Validate, Load',
    schedule='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['datamart', 'etl', 'retail'],
) as dag:

    task_initialize_tables = PythonOperator(
        task_id='initialize_tables',
        python_callable=initialize_tables,
    )

    task_extract_csv = PythonOperator(
        task_id='extract_csv',
        python_callable=extract_csv,
    )

    task_extract_xlsx = PythonOperator(
        task_id='extract_xlsx',
        python_callable=extract_xlsx,
    )

    task_transform = PythonOperator(
        task_id='transform_and_validate',
        python_callable=transform_and_validate,
    )

    task_load = PythonOperator(
        task_id='load_to_datawarehouse',
        python_callable=load_to_datawarehouse,
    )

    # DAG dependency chain:
    # initialize_tables
    #   -> extract_csv  \
    #                    -> transform_and_validate -> load_to_datawarehouse
    #   -> extract_xlsx /

    task_initialize_tables >> [task_extract_csv, task_extract_xlsx]
    [task_extract_csv, task_extract_xlsx] >> task_transform
    task_transform >> task_load
