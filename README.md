# Proyecto Integrador Final: Plataforma de Analítica Cloud y Sostenibilidad (FinOps & GreenOps)

Plataforma Multi-Tenant de Ingesta Batch/Streaming, Arquitectura Medallion, Serving NoSQL en DataStax AstraDB y Machine Learning con Spark MLlib — **Autora:** Cintia Juárez

---

## 📌 Descripción del Proyecto

Este repositorio contiene la arquitectura e implementación base para la ingesta y almacenamiento de datos en un **Data Lake Medallion** (zona Bronze) utilizando **Apache Spark (PySpark)** en **Google Colab**. 

El sistema implementa una **arquitectura híbrida (Lambda)** que permite la ingesta determinista de archivos maestros/facturación mediante **procesamiento Batch** y el consumo continuo de eventos de telemetría y uso mediante **Structured Streaming** con tolerancia a fallos.

---

## 🏗️ Arquitectura del Data Lake

El Data Lake está estructurado bajo el patrón **Medallion Architecture** dentro de Google Drive:

```text
/content/drive/MyDrive/Minería de Datos II/Proyectos/datalake/
├── landing/                   # Archivos de origen inmutables (.csv y .jsonl)
│   ├── customers_orgs.csv
│   ├── users.csv
│   ├── resources.csv
│   ├── support_tickets.csv
│   ├── marketing_touches.csv
│   ├── nps_surveys.csv
│   ├── billing_monthly.csv
│   └── usage_events_stream/   # Micro-lotes de eventos JSONL (v1 y v2)
├── bronze/                    # Formato Parquet + Metadatos de auditoría
│   ├── customers_orgs/
│   ├── users/
│   ├── resources/
│   ├── support_tickets/
│   ├── marketing_touches/
│   ├── nps_surveys/
│   ├── billing_monthly/
│   └── usage_events/
└── checkpoints/               # Estado de Structured Streaming para tolerancia a fallos
    └── usage_events/

```

🛠️ Requisitos Previos e Infraestructura
Entorno de Cómputo: Google Colab (Python 3.10+ / Java Runtime Environment 11).

Almacenamiento: Cuenta de Google Drive con la estructura de carpetas configurada.

Bibliotecas Necesarias: pyspark, findspark, cassandra-driver (se instalan automáticamente en el notebook) y el Secure Connect Bundle (.zip) de AstraDB en Google Drive.

🚀 Guía de Instalación y Ejecución Paso a Paso
Paso 1: Configurar el Almacenamiento en Google Drive
Accede a tu Google Drive.

Crea la siguiente ruta de carpetas:
MyDrive/Minería de Datos II/Proyectos/datalake/landing/

Copia los archivos del dataset provistos por la materia dentro de la carpeta landing/:

Deposita los 7 archivos .csv directamente en landing/.

Deposita la carpeta usage_events_stream/ (con sus archivos .jsonl) dentro de landing/.

Paso 2: Cargar el Notebook en Google Colab
Abre Google Colab.

Sube el notebook del proyecto (Proyecto_final_CintiaJuarez.ipynb).

Asegúrate de estar conectado a una instancia de runtime estándar (CPU es suficiente).

Paso 3: Ejecución de las Celdas del Notebook
El notebook está organizado en 4 bloques secuenciales:

1. Setup e Inicialización de PySpark
Monta Google Drive e instala e inicializa la sesión de Spark:

```
from google.colab import drive
drive.mount('/content/drive')

!pip install -q pyspark findspark

import findspark
findspark.init()

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("DataLake_Ingestion_Bronze") \
    .config("spark.sql.parquet.compression.codec", "snappy") \
    .getOrCreate()
```

2. Definición de Rutas y Esquemas Explícitos (StructType)
Establece la ruta base /content/drive/MyDrive/Minería de Datos II/Proyectos/datalake y declara los esquemas explícitos para garantizar el tipado estricto y el soporte de evolución de esquemas v1/v2 (genai_tokens, carbon_kg).

3. Ingesta Batch a Capa Bronze (Maestros y Facturación)
Ejecuta la lectura de los 7 archivos CSV e inserta metadatos de auditoría (ingest_ts y source_file), guardando el resultado en formato Parquet en la zona /bronze/.

4. Ingesta Streaming a Capa Bronze (usage_events_stream)
Ejecuta la ingesta continua utilizando Structured Streaming:

```
events_stream_df = spark.readStream \
    .schema(events_schema) \
    .json(f"{LANDING_PATH}/usage_events_stream") \
    .withColumn("ingest_ts", current_timestamp()) \
    .withColumn("source_file", input_file_name())

query = events_stream_df.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("checkpointLocation", CHECKPOINT_PATH) \
    .option("path", f"{BRONZE_PATH}/usage_events") \
    .start()

# Aguarda el procesamiento del micro-lote inicial y detiene el stream de forma limpia
import time
time.sleep(10)
query.stop()
```

Paso 4: Verificación de Resultados
Al finalizar la ejecución de la última celda del notebook, se desplegarán en pantalla los logs de validación:

Esquema Parquet generado en la Capa Bronze.

Conteo total de registros procesados.

Muestra de los primeros 3 registros confirmando las columnas técnicas agregadas (ingest_ts y source_file).

📋 Resumen de Decisiones de Arquitectura
Formatos: Se seleccionó Parquet por su compresión columnar y eficiencia en lectura I/O distribuida.

Campos Técnicos: Todas las tablas Bronze incluyen ingest_ts (TimestampType) e source_file (StringType) para garantizar la trazabilidad y el linaje de datos.

Control de Fallos: Implementación de checkpointLocation para reanudar flujos streaming en caso de interrupción de runtime en Colab.


---

## 🛡️ Gobernanza de Datos: Políticas de Retención y Metadatos Técnicos

Para garantizar la calidad, auditabilidad y correcta promoción de datos a lo largo del Data Lake Medallion, se definen las siguientes políticas de retención, particionamiento y metadatos técnicos obligatorios por zona:

| Zona del Data Lake | Formato de Archivo | Estrategia de Particionamiento | Política de Retención | Metadatos Técnicos Obligatorios |
| :--- | :--- | :--- | :--- | :--- |
| **Landing (Raw)** | JSONL / CSV crudo | Sin particionar (`/landing/source/`) | 30 días (Inmutable, solo lectura) | `file_path`, `received_at` |
| **Bronze (Raw estándar)** | Parquet | Sin particionar maestros pequeños; por tipo en eventos | 90 días | `ingest_ts`, `source_file`, `schema_version` |
| **Silver (Conformado)** | Parquet | Particionado por fecha (`year`, `month`) o `service` | 365 días | `processed_ts`, `quality_flag`, `quarantine_reason` |
| **Gold (Marts)** | Parquet / Cassandra | Por `org_id` y `usage_date` (*Query-First*) | Indefinido / Histórico de negocio | `mart_created_ts`, `aggregation_grain` |
| **Quarantine (Errores)**| Parquet | Particionado por `quarantine_reason` y fecha | 180 días (para auditoría y re-procesamiento) | `failed_rule`, `quarantined_ts`, `raw_payload` |

---

## 🚀 Ejecución del Pipeline End-to-End (Silver -> Gold -> AstraDB -> Spark ML)

### Paso 1: Procesamiento y Calidad en Capa Silver
1. Ejecutar la celda de perfilado cuantitativo de datos de Bronze.
2. Correr el pipeline de limpieza y filtrado de reglas de calidad.
3. Verificar que los registros válidos se promuevan a `/silver/usage_events` y los inválidos se aíslen en `/silver/quarantine/usage_events_quarantine`.

### Paso 2: Feature Engineering y Joins
1. Ejecutar el join de enriquecimiento entre eventos Silver y la dimensión `customers_orgs`.
2. Verificar la generación de las métricas derivadas: `daily_cost_usd`, `requests_count`, `genai_tokens_cnt` y `carbon_kg_val`.

### Paso 3: Agregación en Capa Gold (Mart FinOps)
1. Ejecutar la agregación por grano diario y servicio `(org_id, usage_date, service)`.
2. Persistir el mart en Parquet en `/gold/org_daily_usage_by_service`.

### Paso 4: Capa Serving Real en DataStax AstraDB y Pruebas CQL
1. Conectar al clúster serverless en DataStax AstraDB (`cloud-analytics-db`, keyspace `cloud_analytics`) utilizando el *Secure Connect Bundle* (`.zip`) y el *Application Token* ingresado dinámicamente mediante `getpass` (sin credenciales expuestas en el código).
2. Crear la tabla *Query-First* `org_daily_usage_by_service` y cargar los 11,050 registros desde Gold mediante lotes concurrentes (`UPSERT`).
3. Verificar idempotencia real (conteo invariable en 11,050 filas tras re-ejecución) y ejecutar las dos consultas CQL operativas filtrando por clave de partición (`org_id`).

### Paso 5: Componente Analítico / Machine Learning (Spark MLlib)
1. Construir el dataset agregado por organización a partir de Gold y `customers_orgs`.
2. Entrenar un pipeline de segmentación no supervisada (`VectorAssembler` -> `StandardScaler` -> `KMeans` con $k=3$) para clasificar a las 80 organizaciones según consumo, requests, tokens GenAI y huella de carbono (**Silhouette Score: 0.4717**).
3. Persistir los perfiles asignados en `/gold/org_consumption_clusters`.

### Paso 6: Suite de Pruebas Automatizadas (`assert`)
1. Ejecutar las 6 pruebas de integridad de extremo a extremo que validan conteos en Bronze (`43,200` eventos y `80` orgs), conservación de registros entre Silver (`40,956`) y Cuarentena (`2,244`), reglas de negocio en Gold (`11,050` filas), sincronización con AstraDB y salida de Spark ML.

---

## 📊 Resumen de Resultados Verificados, Seguridad y Limitaciones

* **Ownership (Responsables):** Ingeniería de Datos (ingesta y calidad Bronze/Silver), Equipo FinOps & GreenOps (definición de KPIs y marts Gold) y Ciencia de Datos (modelos de segmentación ML).
* **Seguridad y Credenciales:** Cero secretos versionados en GitHub; autenticación mTLS con AstraDB mediante *Secure Connect Bundle* privado en Drive y solicitud interactiva de token (`getpass`).
* **Limitaciones y Próximos Pasos:** Ejecución ejecutada sobre entorno single-node (`local[*]`) en Google Colab; el conteo global (`SELECT COUNT(*)`) en AstraDB se restringe únicamente a la validación de idempotencia. Como evolución futura se propone orquestación con Apache Airflow y tableros ejecutivos conectados a AstraDB.
