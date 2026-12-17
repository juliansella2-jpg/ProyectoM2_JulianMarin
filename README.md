README OFICIAL — PROYECTO INTEGRADOR 2: FLEETLOGIX
Optimización de Operaciones Logísticas, Pipeline ETL Automatizado y Arquitectura Cloud
•	Autor: Julian Alberto Marín García
•	Programa: Data Science & Data Engineering — Proyecto Integrador M2 (PIM2)
•	Alcance Operativo: Flota de 200 vehículos en 5 ciudades principales de Colombia (Bogotá, Medellín, Cali, Barranquilla y Cartagena)
•	Volumen de Datos Procesado: 505,650 registros relacionales (OLTP) transformados hacia Data Warehouse dimensional (OLAP)
•	Fecha de Documentación: Diciembre 2026
---
1. Descripción del Proyecto
FleetLogix es una solución integral de ingeniería y ciencia de datos diseñada para modernizar la infraestructura analítica y operativa de una empresa de transporte y logística de última milla que opera una flota de 200 vehículos a través de 5 ciudades principales en Colombia (Bogotá, Medellín, Cali, Barranquilla y Cartagena). Ante las limitaciones de sistemas heredados (legacy) y hojas de cálculo aisladas, el proyecto establece una arquitectura de datos de extremo a extremo que abarca desde el almacenamiento transaccional hasta la analítica empresarial y el procesamiento en tiempo real en la nube.
Objetivos Estratégicos y Técnicos
•	Modelado y Población Transaccional (OLTP): Implementar y poblar un esquema relacional normalizado en PostgreSQL 15+ compuesto por 6 tablas maestras y transaccionales con 505,650 registros sintéticos coherentes, garantizando integridad referencial, reglas de negocio realistas y reproducibilidad determinista.
•	Analítica Operativa y Optimización SQL: Resolver problemas críticos del negocio mediante consultas SQL avanzadas (CTEs, Window Functions como RANK(), LAG(), LEAD(), promedios móviles y tablas pivote) y optimizar el rendimiento en más de un 20%–50% mediante índices compuestos y parciales validados con EXPLAIN ANALYZE.
•	Data Warehouse Dimensional y Pipeline ETL Automatizado: Diseñar un Modelo Estrella bajo la metodología de Kimball en Snowflake (esquema ANALYTICS) y desarrollar un pipeline ETL automatizado en Python (AVANCE3.py) con validación de calidad, cálculo de KPIs operativos/financieros, control histórico SCD Tipo 2 y ejecución diaria programada.
•	Arquitectura Cloud Serverless en AWS: Diseñar y automatizar mediante infraestructura como código (boto3) una arquitectura híbrida y serverless en AWS (RDS, S3, DynamoDB, AWS Lambda, API Gateway, EventBridge, Kinesis y SNS) para monitoreo de entregas en tiempo real, cálculo dinámico de tiempos estimados de llegada (ETA) y alertas tempranas por desvío de ruta.
---
2. Arquitectura del Proyecto
La arquitectura de FleetLogix se organiza en cuatro capas desacopladas que integran procesamiento transaccional, analítica histórica en Data Warehouse y eventos operativos en tiempo real:
Flujo de Datos End-to-End
[ Capa 1: Origen Transaccional (OLTP) ]
  PostgreSQL 15+ (Base de datos: fleetlogix | 6 tablas | 505,650 registros)
  ├── Maestras: vehicles (200), drivers (400), routes (50)
  └── Transaccionales: trips (100,000), deliveries (400,000), maintenance (5,000)
          │
          ▼  Extracción diaria automatizada (SQL + pandas | delivery_status = 'delivered')
[ Capa 2: Procesamiento y Calidad (Pipeline ETL en Python - AVANCE3.py) ]
  ├── Limpieza y validación: tiempos no negativos, peso lógico (0 < kg < 10,000)
  ├── Cálculo de KPIs: puntualidad (<= 30 min), entregas/hora, eficiencia km/L, costo e ingreso
  └── Control de versiones históricas: SCD Tipo 2 en conductores y vehículos
          │
          ▼  Carga transaccional por lotes (snowflake-connector-python | commit / rollback)
[ Capa 3: Data Warehouse Analítico (OLAP - Snowflake: FLEETLOGIX_DW.ANALYTICS) ]
  ├── Tabla de Hechos: fact_deliveries (granularidad por entrega completada)
  ├── Dimensiones: dim_date, dim_time, dim_customer, dim_driver (SCD T2), dim_vehicle (SCD T2), dim_route
  ├── Resumen y Auditoría: daily_totals (KPIs consolidados por lote) y staging_daily_load (VARIANT)
  └── Gobernanza y Seguridad: Time Travel (30 días), Secure Views (v_sales_deliveries, v_operations_deliveries) y Roles RBAC
          │
          ┼── Paralelo: Operación en Tiempo Real y Respaldo Cloud (AWS - us-east-1)
          ▼
[ Capa 4: Arquitectura Cloud Serverless (AWS) ]
  ├── Amazon RDS (PostgreSQL 15.4, db.t3.micro, 20 GB gp2, snapshots y backups de 7 días)
  ├── Amazon S3 (Bucket fleetlogix-data: raw-data/, processed-data/, backups/, logs/ + ciclo de vida Glacier a 90 días)
  ├── Amazon DynamoDB (Modo PAY_PER_REQUEST: deliveries_status, vehicle_tracking, routes_waypoints, alerts_history)
  └── AWS Lambda + Triggers:
        1. lambda_verificar_entrega  ◄── API Gateway (POST /deliveries/verify)
        2. lambda_calcular_eta       ◄── Amazon EventBridge (cada 5 minutos)
        3. lambda_alerta_desvio      ◄── Amazon Kinesis Stream (GPS) ──► Amazon SNS (alertas > 5 km)
Decisiones Técnicas Clave
1.	Separación OLTP / OLAP: Se mantiene PostgreSQL enfocado en la integridad transaccional y consultas operativas indexadas, delegando las agregaciones históricas y el análisis multidimensional a Snowflake (FLEETLOGIX_WH, tamaño XSMALL con AUTO_SUSPEND = 60s).
2.	Manejo Histórico SCD Tipo 2: En dim_driver y dim_vehicle, cualquier cambio relevante en atributos operativos cierra la vigencia del registro previo (is_current = FALSE, valid_to = fecha_cambio) e inserta una nueva versión vigente (valid_to = '9999-12-31', is_current = TRUE).
3.	Resiliencia y Trazabilidad: Cada ejecución del pipeline asigna un batch_id único basado en timestamp, registra métricas en etl_pipeline.log y ejecuta rollback() ante cualquier excepción en Snowflake para impedir cargas parciales.
---

