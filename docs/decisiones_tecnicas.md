# Documento de Decisiones Técnicas

Este documento detalla las decisiones arquitectónicas y de diseño tomadas durante el desarrollo del pipeline ETL para DataMart S.A.S.

## 1. Diseño del Modelo del Repositorio Analítico (Data Warehouse)

Se implementó un diseño híbrido tipo estrella (Star Schema) enfocado en la flexibilidad y en responder las preguntas de negocio. 

### Tablas Principales:
* **`dim_products`**: Almacena información única por código de producto (`stock_code`). Garantiza que el nombre (descripción) sea consistente en todos los análisis.
* **`fact_sales`**: Almacena únicamente las transacciones de ventas reales (donde la cantidad es mayor a 0 y el precio es válido). Permite responder a detalle el comportamiento de compra a nivel transaccional.
* **`fact_returns`**: Almacena las devoluciones (transacciones donde la cantidad es menor o igual a 0). Separar las devoluciones en una tabla de hechos distinta hace que el cálculo de ventas y devoluciones sea claro y evita mezclar signos en los agregados de sumas.
* **`fact_daily_product_revenue`**: Una tabla agregada que pre-calcula el revenue bruto y el revenue de devoluciones por fecha y producto. Esto responde directamente al requisito de *calcular y almacenar el revenue bruto y neto* y facilita reportes rápidos.
* **`rejected_records`**: Una tabla de auditoría para guardar todos los registros que incumplen reglas de calidad básicas (ej. precio unitario menor o igual a 0).

### Diagrama Entidad-Relación (ERD) del Modelo en Estrella

```mermaid
erDiagram
    dim_products {
        string product_code PK
        string description
        string category
    }
    fact_sales {
        int id PK
        string invoice_no
        string product_code FK
        string customer_id
        timestamp sale_date
        int quantity
        numeric unit_price
        string country
        numeric gross_revenue
    }
    fact_returns {
        int id PK
        string invoice_no
        string product_code FK
        string customer_id
        timestamp return_date
        int quantity
        numeric unit_price
        string country
        numeric return_amount
    }
    fact_daily_product_revenue {
        int id PK
        date sale_date
        string product_code FK
        numeric gross_revenue
        numeric return_amount
        numeric net_revenue
    }
    rejected_records {
        int id PK
        string source_file
        string rejection_reason
        string original_data
        timestamp created_at
    }
    dim_products ||--o{ fact_sales : "tiene"
    dim_products ||--o{ fact_returns : "tiene"
    dim_products ||--o{ fact_daily_product_revenue : "tiene"
```

## 2. Resolución de Casos Ambiguos

1. **Transacciones sin Customer ID:**
   * **Decisión:** Se incluyeron en el análisis asignándoles el valor `UNKNOWN`.
   * **Justificación:** Si bien no podemos trazar el comportamiento a un usuario específico, estas transacciones aún representan ventas y movimientos de inventario válidos que impactan el revenue total de la empresa. Excluirlas alteraría los reportes financieros.

2. **Descripciones de productos inconsistentes:**
   * **Decisión:** Se normalizaron todos los `stock_code` (mayúsculas sin espacios) y para el caso de las descripciones, se asignó a la dimensión de productos (`dim_products`) el primer nombre encontrado o el más reciente, convirtiéndolo a mayúsculas y eliminando espacios en blanco extra.
   * **Justificación:** Necesitamos un nombre canónico para el análisis. Tomar el primer valor encontrado simplifica el ETL al evitar agregaciones complejas (como la moda) que ralentizan el procesamiento, logrando un catálogo unificado rápidamente.

3. **Solapamiento / Duplicados entre Kaggle Datasets:**
   * **Decisión:** Se usó una clave compuesta `['invoice_no', 'stock_code', 'quantity', 'invoice_date', 'customer_id']` para eliminar duplicados exactos tras unir ambos archivos.
   * **Justificación:** Dado que ambos datasets podrían haber capturado los mismos registros operacionales en la fecha de corte, usar todas las columnas operativas como clave garantiza que no borramos compras legítimas múltiples del mismo ítem en una factura, pero sí borramos importaciones repetidas del mismo registro.

## 3. Idempotencia del DAG

El DAG se ha diseñado de forma **idempotente** bajo las siguientes características:
* **Ejecución Local de Pandas y Carga Limpia:** Puesto que estamos procesando el historial completo proporcionado (archivos estáticos), la estrategia elegida es truncar (`TRUNCATE TABLE CASCADE`) las tablas de hechos antes de cada carga en lugar de hacer `INSERT`. 
* Si se corriera el DAG dos o más veces en el mismo día con los mismos datos de origen, el resultado final en el Data Warehouse será exactamente el mismo, previniendo duplicación de data. Para pipelines estrictamente incrementales en producción (no es el caso aquí dado el formato de volcado de los archivos raw), la estrategia mutaría a un `DELETE` filtrando por el `sale_date` que se está procesando o un `UPSERT` basado en llaves primarias.
