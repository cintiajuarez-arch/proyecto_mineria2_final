# Registro de Decisiones de Arquitectura y Diseño (ADR / DECISIONS)

**Proyecto:** Plataforma Multi-Tenant de Analítica Cloud y Sostenibilidad (FinOps & GreenOps)  
**Autora:** Cintia Juárez  
**Fecha:** Diciembre 2026

---

## ADR-01: Adopción de Arquitectura Medallion con Cuarentena Explícita
* **Contexto:** Los eventos de uso en streaming (`usage_events_stream`) presentan duplicados, cambios de esquema entre versiones (`v1` y `v2` con `genai_tokens` y `carbon_kg`) y anomalías en costos o identificadores.
* **Decisión:** Implementar una estructura de zonas **Bronze -> Silver / Quarantine -> Gold**, aislando los registros inválidos en una tabla física independiente (`usage_events_quarantine`) con trazabilidad del motivo de rechazo (`quarantine_reason`).
* **Trade-off:** Mayor consumo de almacenamiento en disco frente a eliminar registros silenciosamente (`DROP`), pero garantiza auditoría completa, conservación del 100% de los eventos ingeridos (`40,956` válidos + `2,244` en cuarentena = `43,200` totales) y capacidad de reprocesamiento.

## ADR-02: Deduplicación en Streaming mediante Watermark e Idempotencia en Batch
* **Contexto:** En entornos de ingesta continua y re-ejecuciones de notebooks en Google Colab, existe riesgo de duplicación de eventos o tablas maestras.
* **Decisión:** 
  * En **Structured Streaming**, aplicar `.withWatermark("event_ts", "10 minutes")` seguido de `.dropDuplicatesWithinWatermark(["event_id"])` antes de persistir en Bronze.
  * En **Ingesta Batch**, aplicar `.dropDuplicates()` sobre claves primarias de negocio y escritura idempotente en modo `overwrite`.
* **Trade-off:** El manejo de estado del watermark añade una ligera sobrecarga de memoria en el driver de Spark, pero evita que micro-lotes repetidos distorsionen las métricas financieras en Gold.

## ADR-03: Estrategia de Particionamiento Físico en Data Lake (Parquet + Snappy)
* **Contexto:** Evitar carpetas de partición con valores nulos (`__HIVE_DEFAULT_PARTITION__`) y optimizar consultas analíticas por dominio.
* **Decisión:** 
  * En **Bronze**, particionar `usage_events` por `service` y `customers_orgs` por `country`.
  * En **Silver**, particionar `usage_events` y `usage_events_enriched` por `service` y `event_date` (tras filtrar valores nulos hacia Cuarentena).
* **Trade-off:** Se evitó particionar por columnas de alta cardinalidad como `org_id` en el Data Lake para prevenir el problema de *small files*, reservando el acceso por `org_id` para la capa NoSQL en AstraDB.

## ADR-04: Tolerancia a Créditos/Ajustes Menores en Reglas de Calidad de Costos
* **Contexto:** Los eventos de facturación cloud incluyen ocasionalmente pequeños créditos o ajustes promocionales negativos.
* **Decisión:** Definir la regla de negocio `cost_usd_increment >= -0.01` en Silver, enviando a cuarentena únicamente valores nulos o descuentos anómalos inferiores a ese umbral.
* **Impacto:** Refleja fielmente el comportamiento real de facturación FinOps sin descartar eventos legítimos de ajuste.

## ADR-05: Modelado Query-First en DataStax AstraDB (Apache Cassandra Serverless)
* **Contexto:** La capa de consulta operativa requiere responder rápidamente por organización (`org_id`) en rangos de fechas o fechas puntuales, sin permitir levantamiento de nodos locales en Colab.
* **Decisión:** Desplegar la tabla `org_daily_usage_by_service` en DataStax AstraDB (`cloud-analytics-db`, keyspace `cloud_analytics`) con clave primaria compuesta `PRIMARY KEY ((org_id), usage_date, service)` y ordenamiento `CLUSTERING ORDER BY (usage_date DESC, service ASC)`.
* **Idempotencia y Seguridad:** La carga se realiza mediante lotes concurrentes (`UPSERT`), garantizando que re-ejecuciones mantengan exactamente `11,050` registros sin duplicados. Las credenciales se gestionan mediante *Secure Connect Bundle* (mTLS) fuera del repositorio y entrada interactiva de token (`getpass`).

## ADR-06: Segmentación No Supervisada de Organizaciones con Spark MLlib
* **Contexto:** Proveer inteligencia accionable sobre patrones de gasto, uso de GenAI y sostenibilidad ambiental entre los 80 clientes multi-tenant.
* **Decisión:** Construir un pipeline reproducibe en `pyspark.ml` (`VectorAssembler` -> `StandardScaler` -> `KMeans` con $k=3$ y `seed=42`) sobre métricas agregadas por organización.
* **Resultado:** Se obtuvo un **Silhouette Score de 0.4717**, identificando tres segmentos claros (bajo consumo, consumo medio y alto consumo intensivo en GenAI) persistidos en `gold/org_consumption_clusters`.
