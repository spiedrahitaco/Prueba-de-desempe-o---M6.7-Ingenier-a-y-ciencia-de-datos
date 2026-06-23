-- create_tables.sql

-- Tabla de log para registros rechazados
CREATE TABLE IF NOT EXISTS rejected_records (
    id SERIAL PRIMARY KEY,
    source_file VARCHAR(255),
    rejection_reason VARCHAR(255),
    original_data TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Dimensión de Productos
CREATE TABLE IF NOT EXISTS dim_products (
    product_code VARCHAR(50) PRIMARY KEY,
    description VARCHAR(255),
    category VARCHAR(50)
);

-- Hechos: Ventas
CREATE TABLE IF NOT EXISTS fact_sales (
    id SERIAL PRIMARY KEY,
    invoice_no VARCHAR(50),
    product_code VARCHAR(50),
    customer_id VARCHAR(50),
    sale_date TIMESTAMP,
    quantity INT,
    unit_price NUMERIC(10, 2),
    country VARCHAR(100),
    gross_revenue NUMERIC(10, 2)
);

-- Hechos: Devoluciones
CREATE TABLE IF NOT EXISTS fact_returns (
    id SERIAL PRIMARY KEY,
    invoice_no VARCHAR(50),
    product_code VARCHAR(50),
    customer_id VARCHAR(50),
    return_date TIMESTAMP,
    quantity INT,
    unit_price NUMERIC(10, 2),
    country VARCHAR(100),
    return_amount NUMERIC(10, 2)
);

-- Hechos agregados: Revenue Diario por Producto
-- Almacena el revenue bruto y neto como pide el negocio
CREATE TABLE IF NOT EXISTS fact_daily_product_revenue (
    id SERIAL PRIMARY KEY,
    sale_date DATE,
    product_code VARCHAR(50),
    gross_revenue NUMERIC(12, 2),
    return_amount NUMERIC(12, 2),
    net_revenue NUMERIC(12, 2),
    UNIQUE(sale_date, product_code)
);
