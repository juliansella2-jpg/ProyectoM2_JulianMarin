-- FleetLogix: migración no destructiva del esquema existente.
-- Ejecutar antes del nuevo ETL con un rol autorizado sobre las tablas.
USE WAREHOUSE FLEETLOGIX_WH;
USE DATABASE FLEETLOGIX_DW;
USE SCHEMA ANALYTICS;

-- No recrear dimensiones ni hechos. El Python asigna las llaves explícitamente.
CREATE TABLE IF NOT EXISTS daily_totals (
    total_date DATE,
    total_deliveries INT,
    avg_delivery_time DECIMAL(10,2),
    avg_fuel_efficiency DECIMAL(10,2),
    total_revenue DECIMAL(20,2),
    etl_batch_id INT,
    load_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
ALTER TABLE daily_totals ALTER COLUMN total_revenue SET DATA TYPE NUMBER(20,2);

-- Comprobación previa y posterior: no debería devolver filas.
SELECT delivery_id, COUNT(*) AS repeticiones
FROM fact_deliveries GROUP BY delivery_id HAVING COUNT(*) > 1;

-- Ejecutar también después del ETL para comprobar las seis dimensiones.
SELECT 'DIM_DATE' AS tabla, COUNT(*) AS registros FROM dim_date
UNION ALL SELECT 'DIM_TIME', COUNT(*) FROM dim_time
UNION ALL SELECT 'DIM_CUSTOMER', COUNT(*) FROM dim_customer
UNION ALL SELECT 'DIM_DRIVER', COUNT(*) FROM dim_driver
UNION ALL SELECT 'DIM_VEHICLE', COUNT(*) FROM dim_vehicle
UNION ALL SELECT 'DIM_ROUTE', COUNT(*) FROM dim_route
UNION ALL SELECT 'FACT_DELIVERIES', COUNT(*) FROM fact_deliveries
UNION ALL SELECT 'DAILY_TOTALS', COUNT(*) FROM daily_totals;

-- Revisar entregas sin dimensión asociada. Idealmente todos los valores son cero.
SELECT COUNT(*) AS total_hechos,
       COALESCE(COUNT_IF(d.date_key IS NULL), 0) AS sin_fecha,
       COALESCE(COUNT_IF(ts.time_key IS NULL), 0) AS sin_hora_programada,
       COALESCE(COUNT_IF(td.time_key IS NULL), 0) AS sin_hora_entrega,
       COALESCE(COUNT_IF(c.customer_key IS NULL), 0) AS sin_cliente,
       COALESCE(COUNT_IF(dr.driver_key IS NULL), 0) AS sin_conductor,
       COALESCE(COUNT_IF(v.vehicle_key IS NULL), 0) AS sin_vehiculo,
       COALESCE(COUNT_IF(r.route_key IS NULL), 0) AS sin_ruta
FROM fact_deliveries f
LEFT JOIN dim_date d ON f.date_key=d.date_key
LEFT JOIN dim_time ts ON f.scheduled_time_key=ts.time_key
LEFT JOIN dim_time td ON f.delivered_time_key=td.time_key
LEFT JOIN dim_customer c ON f.customer_key=c.customer_key
LEFT JOIN dim_driver dr ON f.driver_key=dr.driver_key
LEFT JOIN dim_vehicle v ON f.vehicle_key=v.vehicle_key
LEFT JOIN dim_route r ON f.route_key=r.route_key;

SELECT * FROM daily_totals ORDER BY total_date DESC;
