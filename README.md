# Pipeline ETL con Apache Airflow y PostgreSQL para DataMart S.A.S.

Este repositorio contiene la solución a la prueba técnica para implementar un Data Warehouse y un Pipeline ETL usando Apache Airflow, Docker y PostgreSQL.

## Requisitos Previos

* **Docker** y **Docker Compose** instalados en tu máquina.
* **Archivos Raw**: Antes de iniciar, asegúrate de haber colocado los archivos `data.csv` y `online_retail_II.xlsx` dentro de la carpeta `data/raw/` de este proyecto.

## Estructura del Proyecto

```text
.
├── dags/                  # Código del DAG de Airflow (etl_datamart_dag.py)
├── data/
│   └── raw/               # (Aquí deben ir los archivos CSV/XLSX)
├── docs/                  # Documentación de decisiones técnicas
├── logs/                  # Logs generados por Airflow
├── plugins/               # Plugins de Airflow (vacío por defecto)
├── scratch/               # Scripts de prueba temporales
├── sql/                   # Scripts DDL y consultas de negocio
├── .env.example           # Variables de entorno de ejemplo
├── docker-compose.yml     # Orquestación de contenedores
├── Dockerfile             # Imagen personalizada de Airflow con dependencias
└── requirements.txt       # Dependencias de Python (pandas, openpyxl, etc.)
```

## Instrucciones de Ejecución

Sigue estos pasos para levantar el entorno completo y ejecutar el pipeline desde cero.

### Paso 1: Configurar Variables de Entorno

Copia el archivo de ejemplo para crear tu archivo `.env` local:
```bash
cp .env.example .env
```
Asegúrate de que dentro del archivo `.env` estén configuradas tus credenciales. El entorno viene preparado para conectar al Data Warehouse en la base de datos remota (`15.204.173.204:6432`). 
*NOTA: Si la contraseña tiene caracteres especiales como `*`, asegúrate de usar su código URL (`%2A`) en la cadena de conexión.*

### Paso 2: Levantar el Entorno Docker

Abre tu terminal en la raíz del proyecto y ejecuta:

```bash
docker-compose up -d --build
```

Esto iniciará los siguientes servicios:
1. `postgres`: Base de datos local exclusiva para metadatos de Airflow.
2. `airflow-init`: Contenedor efímero que inicializa la DB de metadatos, crea un usuario administrador (`admin`/`admin`) y carga automáticamente las Conexiones y Variables.
3. `airflow-webserver`: La UI de Airflow (disponible en http://localhost:8080).
4. `airflow-scheduler`: El orquestador que ejecuta las tareas.

Espera un par de minutos a que todos los contenedores reporten "healthy". Puedes verificarlo ejecutando `docker-compose ps`.

### Paso 3: Validar Conexiones y Variables en Airflow

1. Ingresa a **http://localhost:8080** desde tu navegador.
2. Inicia sesión con:
   * **Username:** admin
   * **Password:** admin
3. En el menú superior, ve a **Admin -> Connections**.
   Verás una conexión llamada `DW_POSTGRES`. Esta conexión apunta al Data Warehouse remoto.
4. Ve a **Admin -> Variables**.
   Verás las variables `RAW_DATA_PATH` y `TARGET_SCHEMA`.

*(La inicialización carga esto automáticamente a través de las variables de entorno en el `docker-compose.yml` (`AIRFLOW_CONN_DW_POSTGRES` y `AIRFLOW_VAR_`))*

### Paso 4: Ejecutar el DAG

1. En la página principal de Airflow (sección **DAGs**), busca `etl_datamart_daily`.
2. Verás que está pausado. Haz clic en el **"switch" (botón de encendido)** a la izquierda del nombre para activarlo.
3. Haz clic en el botón de "Play" (▶️) en la columna "Actions" y selecciona **Trigger DAG**.
4. Puedes hacer clic en el DAG y luego en la pestaña **Graph** o **Grid** para ver el progreso de la tarea `process_and_load_data`. Al finalizar, se pondrá en verde.

### Paso 5: Verificar que los datos llegaron al Data Warehouse

Una vez finalizado el DAG exitosamente, puedes conectarte directamente a la base de datos PostgreSQL destino (`15.204.173.204:6432`) utilizando cualquier cliente (ej. DBeaver o pgAdmin) y ejecutar las consultas de negocio disponibles en la carpeta `sql/consultas_negocio.sql` para comprobar que las tablas `dim_products`, `fact_sales`, `fact_returns` y `fact_daily_product_revenue` están llenas de datos válidos y consistentes.

## Documentación Adicional

Por favor, revisa la carpeta `docs/decisiones_tecnicas.md` para conocer el proceso de pensamiento sobre el modelado y la solución de casos ambiguos (ej. registros sin Customer ID o solapamiento de fechas).
