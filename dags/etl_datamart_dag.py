import os
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import create_engine

# Definición del DAG
default_args = {
    'owner': 'datamart',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def _get_postgres_engine():
    hook = PostgresHook(postgres_conn_id='DW_POSTGRES')
    return hook.get_sqlalchemy_engine()

def process_and_load_data(**context):
    print("Iniciando procesamiento de datos...")
    
    # Rutas de archivos (usamos el volumen mapeado)
    data_csv_path = '/opt/airflow/data/raw/data.csv'
    data_xlsx_path = '/opt/airflow/data/raw/online_retail_II.xlsx'
    
    # 1. Extracción
    print("Leyendo data.csv...")
    df_csv = pd.read_csv(data_csv_path, encoding='latin1')
    df_csv.columns = ['invoice_no', 'stock_code', 'description', 'quantity', 'invoice_date', 'unit_price', 'customer_id', 'country']
    df_csv['source'] = 'data.csv'
    
    print("Leyendo online_retail_II.xlsx...")
    df_xlsx = pd.read_excel(data_xlsx_path)
    df_xlsx.columns = ['invoice_no', 'stock_code', 'description', 'quantity', 'invoice_date', 'unit_price', 'customer_id', 'country']
    df_xlsx['source'] = 'online_retail_II.xlsx'
    
    # Unificar datasets
    df_all = pd.concat([df_csv, df_xlsx], ignore_index=True)
    
    # 2. Limpieza y Transformación básica
    print("Transformando y limpiando datos...")
    # Fechas a UTC
    df_all['invoice_date'] = pd.to_datetime(df_all['invoice_date']).dt.tz_localize(None).dt.tz_localize('UTC')
    
    # Manejar CustomerID nulo (regla de negocio/decisión: mantenerlos como 'UNKNOWN')
    df_all['customer_id'] = df_all['customer_id'].fillna('UNKNOWN').astype(str)
    
    # Normalizar códigos de producto
    df_all['stock_code'] = df_all['stock_code'].astype(str).str.upper().str.replace(' ', '')
    
    # Eliminar duplicados exactos en base a columnas clave
    df_all.drop_duplicates(subset=['invoice_no', 'stock_code', 'quantity', 'invoice_date', 'customer_id'], inplace=True)
    
    # 3. Separar registros rechazados (Precio <= 0 en ventas es inválido)
    # Regla: "El precio unitario no puede ser cero ni negativo en una venta válida."
    mask_sales = df_all['quantity'] > 0
    mask_invalid_price = df_all['unit_price'] <= 0
    mask_rejected = mask_sales & mask_invalid_price
    
    df_rejected = df_all[mask_rejected].copy()
    if not df_rejected.empty:
        df_rejected['rejection_reason'] = 'Precio unitario <= 0 en una venta'
        df_rejected['original_data'] = df_rejected.apply(lambda row: row.to_json(), axis=1)
    
    # Nos quedamos con los válidos
    df_valid = df_all[~mask_rejected].copy()
    
    # 4. Construir Dimensión de Productos (Tomamos la descripción más reciente o la primera no nula)
    print("Construyendo dim_products...")
    df_valid['description'] = df_valid['description'].astype(str).str.upper().str.strip()
    dim_products = df_valid[['stock_code', 'description']].dropna().drop_duplicates(subset=['stock_code'], keep='first').copy()
    
    # Integración con la API de Productos (FastAPI)
    import requests
    print("Obteniendo categorías desde Product API...")
    try:
        # Preparamos el payload en lotes
        payload = dim_products[['stock_code', 'description']].to_dict(orient='records')
        response = requests.post("http://product-api:8000/categories/batch", json=payload, timeout=30)
        response.raise_for_status()
        categories_df = pd.DataFrame(response.json())
        dim_products = pd.merge(dim_products, categories_df, on='stock_code', how='left')
        dim_products['category'] = dim_products['category'].fillna('General')
    except Exception as e:
        print(f"Advertencia: Falló conexión a API, usando categoría por defecto. Error: {e}")
        dim_products['category'] = 'General'
        
    # Renombrar stock_code a product_code para que coincida con base de datos
    dim_products.rename(columns={'stock_code': 'product_code'}, inplace=True)
    
    # 5. Hechos de Ventas y Devoluciones
    df_sales = df_valid[df_valid['quantity'] > 0].copy()
    df_returns = df_valid[df_valid['quantity'] <= 0].copy()
    
    # Calcular Gross Revenue para ventas
    df_sales['gross_revenue'] = df_sales['quantity'] * df_sales['unit_price']
    
    # Calcular Return Amount (positivo) para devoluciones
    df_returns['return_amount'] = (df_returns['quantity'].abs()) * df_returns['unit_price']
    
    # 6. Agregado: Revenue Neto Diario por Producto
    # Para ventas
    df_sales_daily = df_sales.groupby([df_sales['invoice_date'].dt.date, 'stock_code'])['gross_revenue'].sum().reset_index()
    df_sales_daily.rename(columns={'invoice_date': 'sale_date'}, inplace=True)
    
    # Para devoluciones
    df_returns_daily = df_returns.groupby([df_returns['invoice_date'].dt.date, 'stock_code'])['return_amount'].sum().reset_index()
    df_returns_daily.rename(columns={'invoice_date': 'sale_date'}, inplace=True)
    
    # Merge para el neto
    df_daily_revenue = pd.merge(df_sales_daily, df_returns_daily, on=['sale_date', 'stock_code'], how='outer').fillna(0)
    df_daily_revenue['net_revenue'] = df_daily_revenue['gross_revenue'] - df_daily_revenue['return_amount']
    
    # 7. Carga en PostgreSQL
    print("Cargando a PostgreSQL...")
    engine = _get_postgres_engine()
    from sqlalchemy import text
    
    with engine.begin() as conn:
        # Idempotencia: Para simplicidad, como procesamos toda la historia, truncamos las tablas de hechos.
        # Alternativa: DELETE FROM basándonos en fechas, pero Truncate es seguro y limpio para esta prueba.
        conn.execute(text("TRUNCATE TABLE fact_sales CASCADE"))
        conn.execute(text("TRUNCATE TABLE fact_returns CASCADE"))
        conn.execute(text("TRUNCATE TABLE fact_daily_product_revenue CASCADE"))
        conn.execute(text("TRUNCATE TABLE rejected_records CASCADE"))
        # dim_products se podría hacer UPSERT, para simplificar hacemos TRUNCATE
        conn.execute(text("TRUNCATE TABLE dim_products CASCADE"))
        
        print("Insertando rejected_records...")
        if not df_rejected.empty:
            df_rejected[['source', 'rejection_reason', 'original_data']].rename(columns={'source': 'source_file'}).to_sql('rejected_records', conn, if_exists='append', index=False)
        
        print("Insertando dim_products...")
        dim_products.to_sql('dim_products', conn, if_exists='append', index=False)
        
        print("Insertando fact_sales...")
        cols_sales = ['invoice_no', 'stock_code', 'customer_id', 'invoice_date', 'quantity', 'unit_price', 'country', 'gross_revenue']
        df_sales[cols_sales].rename(columns={'invoice_date': 'sale_date', 'stock_code': 'product_code'}).to_sql('fact_sales', conn, if_exists='append', index=False)
        
        print("Insertando fact_returns...")
        cols_returns = ['invoice_no', 'stock_code', 'customer_id', 'invoice_date', 'quantity', 'unit_price', 'country', 'return_amount']
        df_returns[cols_returns].rename(columns={'invoice_date': 'return_date', 'stock_code': 'product_code'}).to_sql('fact_returns', conn, if_exists='append', index=False)
        
        print("Insertando fact_daily_product_revenue...")
        df_daily_revenue.rename(columns={'stock_code': 'product_code'}).to_sql('fact_daily_product_revenue', conn, if_exists='append', index=False)
        
    print("Proceso finalizado exitosamente.")

with DAG(
    'etl_datamart_daily',
    default_args=default_args,
    description='Pipeline ETL diario para DataMart S.A.S.',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['datamart', 'etl'],
) as dag:

    # Usamos una sola tarea PythonOperator para coordinar todo el script Pandas,
    # dado que pasamos datos en memoria y Pandas lo hace eficientemente localmente.
    task_process_data = PythonOperator(
        task_id='process_and_load_data',
        python_callable=process_and_load_data,
        provide_context=True
    )

    task_process_data
