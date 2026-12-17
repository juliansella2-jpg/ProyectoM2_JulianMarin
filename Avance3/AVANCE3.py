"""
FleetLogix - Pipeline ETL Automático
Extrae de PostgreSQL, Transforma y Carga en Snowflake
Ejecución diaria automatizada
"""

import psycopg2
import snowflake.connector
import pandas as pd
import numpy as np
from datetime import datetime, timedelta, date
import logging
import schedule
import time
import json
from typing import Dict, List, Tuple
import os
from dotenv import load_dotenv
from pathlib import Path

env_path = Path(__file__).parent / 'credenciales.env'
print(load_dotenv(env_path)) # tiene que imprimir True


## Nos conectamos a Snowflake desde Python
load_dotenv('credenciales.env')

# Configuración de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_pipeline.log'),
        logging.StreamHandler()
    ]
)


# Configuración de conexiones
POSTGRES_CONFIG = {
    'host': os.getenv('PG_HOST'),
    'database': os.getenv('PG_DATABASE'),
    'user': os.getenv('PG_USER'),
    'password': os.getenv('PG_PASSWORD'),
    'port': os.getenv('PG_PORT')
}

SNOWFLAKE_CONFIG = {
    'user': os.getenv('SF_USER'),
    'password': os.getenv('SF_PASSWORD'),
    'account': os.getenv('SF_ACCOUNT'),
    'warehouse': os.getenv('SF_WAREHOUSE'),
    'database': os.getenv('SF_DATABASE'),
    'schema': os.getenv('SF_SCHEMA')
}

class FleetLogixETL:
    def __init__(self):
        self.pg_conn = None
        self.sf_conn = None
        self.batch_id = int(datetime.now().timestamp())
        self.metrics = {
            'records_extracted': 0,
            'records_transformed': 0,
            'records_loaded': 0,
            'errors': 0
        }
    
    def connect_databases(self):
        """Establecer conexiones con PostgreSQL y Snowflake"""
        try:
            # PostgreSQL
            self.pg_conn = psycopg2.connect(**POSTGRES_CONFIG)
            logging.info(" Conectado a PostgreSQL")
            
            # Snowflake
            self.sf_conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
            logging.info(" Conectado a Snowflake")

            
            return True
        except Exception as e:
            logging.error(f" Error en conexión: {type(e).__name__}: {e!r}")
            return False
    
    def extract_daily_data(self) -> pd.DataFrame:
        """Extraer datos del día anterior de PostgreSQL"""
        logging.info(" Iniciando extracción de datos...")
        
        query = """
SELECT  d.delivery_id,
        d.trip_id,
        d.tracking_number,
        d.customer_name,
        d.delivery_address,
        d.package_weight_kg,
        d.scheduled_datetime,
        d.delivered_datetime,
        d.delivery_status,
        d.recipient_signature,
        t.departure_datetime,
        t.arrival_datetime,
        t.fuel_consumed_liters,
        t.total_weight_kg,
        t.status AS trip_status,
        r.route_id,
        r.route_code,
        r.origin_city,
        r.destination_city,
        r.distance_km,
        r.estimated_duration_hours,
        r.toll_cost,
        v.vehicle_id,
        v.license_plate,
        v.vehicle_type,
        v.capacity_kg,
        v.fuel_type,
        v.acquisition_date,
        v.status AS vehicle_status,
        dr.driver_id,
        dr.employee_code,
        dr.first_name || ' ' || dr.last_name AS full_name,
        dr.license_number,
        dr.license_expiry,
        dr.phone,
        dr.hire_date,
        dr.status AS driver_status
FROM deliveries d
INNER JOIN trips t ON d.trip_id = t.trip_id
INNER JOIN vehicles v ON t.vehicle_id = v.vehicle_id
INNER JOIN drivers dr ON t.driver_id = dr.driver_id
INNER JOIN routes r ON t.route_id = r.route_id
WHERE DATE(d.scheduled_datetime) =(
  SELECT DATE(MAX(scheduled_datetime) - INTERVAL '1 day')
  FROM deliveries)
AND d.delivery_status = 'delivered'
"""
        
        try:
            df = pd.read_sql(query, self.pg_conn)
            self.metrics['records_extracted'] = len(df)
            logging.info(f" Extraídos {len(df)} registros")
            return df
        except Exception as e:
            logging.error(f" Error en extracción: {e}")
            self.metrics['errors'] += 1
            return pd.DataFrame()
    
    def transform_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """Transformar datos para el modelo dimensional"""
        logging.info(" Iniciando transformación de datos...")
        
        try:
            # Calcular métricas
            df['delivery_time_minutes'] = (
                (pd.to_datetime(df['delivered_datetime']) - 
                 pd.to_datetime(df['scheduled_datetime'])).dt.total_seconds() / 60
            ).round(2)
            
            df['delay_minutes'] = df['delivery_time_minutes'].apply(
                lambda x: max(0, x) if x > 0 else 0
            )
            
            df['is_on_time'] = df['delay_minutes'] <= 30
            
            # Calcular entregas por hora
            df['trip_duration_hours'] = (
                (pd.to_datetime(df['arrival_datetime']) - 
                 pd.to_datetime(df['departure_datetime'])).dt.total_seconds() / 3600
            ).round(2)
            
            # Agrupar entregas por trip para calcular entregas/hora
            deliveries_per_trip = df.groupby('trip_id').size()
            df['deliveries_in_trip'] = df['trip_id'].map(deliveries_per_trip)
            df['deliveries_per_hour'] = (
                df['deliveries_in_trip'] / df['trip_duration_hours']
            ).round(2)
            
            # Eficiencia de combustible
            df['fuel_efficiency_km_per_liter'] = (
                df['distance_km'] / df['fuel_consumed_liters']
            ).round(2)
            
            # Costo estimado por entrega
            df['cost_per_delivery'] = (
                (df['fuel_consumed_liters'] * 5000 + df['toll_cost']) / 
                df['deliveries_in_trip']
            ).round(2)
            
            # Revenue estimado (ejemplo: $20,000 base + $500 por kg)
            df['revenue_per_delivery'] = (20000 + df['package_weight_kg'] * 500).round(2)

            print(df.columns.tolist())


            # Validaciones de calidad
            df = df[df['delivery_time_minutes'].notna()]
            
            # No permitir pesos fuera de rango
            df = df[(df['package_weight_kg'] > 0) & (df['package_weight_kg'] < 10000)]

            # Campos derivados para dimensiones
            sched_dt = pd.to_datetime(df['scheduled_datetime'], errors='coerce')
            acq_dt = pd.to_datetime(df['acquisition_date'], errors='coerce')
            hire_dt = pd.to_datetime(df['hire_date'], errors='coerce')

            df['age_months'] = (
                ((sched_dt.dt.year - acq_dt.dt.year) * 12 + (sched_dt.dt.month - acq_dt.dt.month))
                .clip(lower=0).fillna(0).astype(int)
            )
            df['experience_months'] = (
                ((sched_dt.dt.year - hire_dt.dt.year) * 12 + (sched_dt.dt.month - hire_dt.dt.month))
                .clip(lower=0).fillna(0).astype(int)
            )
            if 'last_maintenance_date' not in df.columns:
                df['last_maintenance_date'] = pd.NaT
            
            # Manejar cambios históricos (SCD Type 2 para conductor/vehículo)
            df['valid_from'] = pd.to_datetime(df['scheduled_datetime']).dt.date
            df['valid_to'] = pd.to_datetime('9999-12-31')
            df['is_current'] = True
            
            self.metrics['records_transformed'] = len(df)
            logging.info(f" Transformados {len(df)} registros")
            
            return df
            
        except Exception as e:
            logging.error(f" Error en transformación: {e}")
            self.metrics['errors'] += 1
            return pd.DataFrame()
    
    def load_dimensions(self, df: pd.DataFrame) -> Dict[str, Dict]:
        """Cargar o actualizar dimensiones en Snowflake"""
        logging.info(" Cargando dimensiones...")
        
        cursor = self.sf_conn.cursor()
        key_maps: Dict[str, Dict] = {'customer': {}, 'driver': {}, 'vehicle': {}, 'route': {}}
        
        try:
            # --- dim_date y dim_time ---
            all_dt = pd.concat([
                pd.to_datetime(df['scheduled_datetime'], errors='coerce').dropna(),
                pd.to_datetime(df['delivered_datetime'], errors='coerce').dropna()
            ], ignore_index=True)

            dias_es = {0: 'Lunes', 1: 'Martes', 2: 'Miércoles', 3: 'Jueves', 4: 'Viernes', 5: 'Sábado', 6: 'Domingo'}
            meses_es = {
                1: 'Enero', 2: 'Febrero', 3: 'Marzo', 4: 'Abril', 5: 'Mayo', 6: 'Junio',
                7: 'Julio', 8: 'Agosto', 9: 'Septiembre', 10: 'Octubre', 11: 'Noviembre', 12: 'Diciembre'
            }
            for d in sorted({dt.date() for dt in all_dt}):
                d_key = int(d.strftime('%Y%m%d'))
                quarter = int((d.month - 1) // 3 + 1)
                day_of_week = int(d.weekday() + 1)
                day_of_year = int(d.timetuple().tm_yday)
                week_of_year = int(d.isocalendar().week)
                is_weekend = bool(d.weekday() >= 5)

                cursor.execute("""
                    MERGE INTO dim_date t
                    USING (SELECT %s AS date_key) s
                    ON t.date_key = s.date_key
                    WHEN NOT MATCHED THEN INSERT (
                        date_key, full_date, day_of_week, day_name,
                        day_of_month, day_of_year, week_of_year, month_num,
                        month_name, quarter, year, is_weekend,
                        is_holiday, holiday_name, fiscal_quarter, fiscal_year
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    d_key,
                    d_key,
                    d,
                    day_of_week,
                    dias_es[d.weekday()][:10],
                    int(d.day),
                    day_of_year,
                    week_of_year,
                    int(d.month),
                    meses_es[d.month][:10],
                    quarter,
                    int(d.year),
                    is_weekend,
                    False,
                    None,
                    quarter,
                    int(d.year)
                ))
            for t_key in sorted({int(dt.hour) * 100 for dt in all_dt}):
                hr = t_key // 100
                periodo = 'Madrugada' if hr < 6 else ('Mañana' if hr < 12 else ('Tarde' if hr < 18 else 'Noche'))
                am_pm = 'AM' if hr < 12 else 'PM'
                hour_12 = 12 if hr % 12 == 0 else hr % 12
                is_business_hour = bool(8 <= hr <= 18)
                shift = 'Mañana' if 6 <= hr < 14 else ('Tarde' if 14 <= hr < 22 else 'Noche')

                cursor.execute("""
                    MERGE INTO dim_time t
                    USING (SELECT %s AS time_key) s
                    ON t.time_key = s.time_key
                    WHEN NOT MATCHED THEN INSERT (
                        time_key, hour, minute, second, time_of_day,
                        hour_24, hour_12, am_pm, is_business_hour, shift
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    t_key,
                    t_key,
                    hr,
                    0,
                    0,
                    periodo,
                    hr,
                    hour_12,
                    am_pm,
                    is_business_hour,
                    shift
                ))

            # Cargar dim_customer (nuevos clientes)
            cursor.execute("SELECT COALESCE(MAX(customer_key), 0) FROM dim_customer")
            next_customer_key = int(cursor.fetchone()[0]) + 1

            customers = df[['customer_name', 'destination_city']].drop_duplicates(subset=['customer_name'])
            for _, row in customers.iterrows():
                cursor.execute("""
                    MERGE INTO dim_customer c
                    USING (SELECT %s as customer_name) s
                    ON c.customer_name = s.customer_name
                    WHEN NOT MATCHED THEN
                        INSERT (customer_key, customer_name, customer_type, city, first_delivery_date, 
                               total_deliveries, customer_category)
                        VALUES (%s, %s, 'Individual', %s, CURRENT_DATE(), 0, 'Regular')
                """, (row['customer_name'], next_customer_key, row['customer_name'], row['destination_city']))
                next_customer_key += 1

            cust_names = list(customers['customer_name'].unique())
            if cust_names:
                placeholders = ','.join(['%s'] * len(cust_names))
                cursor.execute(f"SELECT customer_name, customer_key FROM dim_customer WHERE customer_name IN ({placeholders})", cust_names)
                key_maps['customer'] = {r[0]: r[1] for r in cursor.fetchall()}

            ## === DIM_DRIVER (SCD Type 2) ===
            cursor.execute("SELECT COALESCE(MAX(driver_key), 0) FROM dim_driver")
            next_driver_key = int(cursor.fetchone()[0]) + 1

            drivers = df[['driver_id','employee_code','full_name','license_number','license_expiry','phone','hire_date','experience_months','driver_status']].drop_duplicates(subset=['driver_id'])
            for _, row in drivers.iterrows():
                cursor.execute("""
                    UPDATE dim_driver
                    SET valid_to = CURRENT_DATE() - 1, is_current = FALSE
                    WHERE driver_id = %s AND is_current = TRUE
                        AND (full_name <> %s OR status <> %s OR phone <> %s)
                """, (int(row['driver_id']), row['full_name'], row['driver_status'], row['phone']))

                cursor.execute("""
                    MERGE INTO dim_driver t
                    USING (SELECT %s AS driver_id) s
                        ON t.driver_id = s.driver_id AND t.is_current = TRUE
                    WHEN NOT MATCHED THEN INSERT (
                        driver_key, driver_id, employee_code, full_name,
                        license_number, license_expiry, phone, hire_date,
                        experience_months, status, performance_category,
                        valid_from, valid_to, is_current
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'Medio', %s, '9999-12-31', TRUE)
                """, (
                    int(row['driver_id']),
                    next_driver_key, int(row['driver_id']),
                    row['employee_code'], row['full_name'],
                    row['license_number'],
                    pd.to_datetime(row['license_expiry']).date() if pd.notna(row['license_expiry']) else None,
                    row['phone'],
                    pd.to_datetime(row['hire_date']).date() if pd.notna(row['hire_date']) else None,
                    int(row['experience_months']) if pd.notna(row['experience_months']) else None,
                    row['driver_status'],
                    date.today()
                ))
                next_driver_key += 1
            
            dids = [int(d) for d in drivers['driver_id'].unique()]
            if dids:
                placeholders = ','.join(['%s'] * len(dids))
                cursor.execute(
                    f"SELECT driver_id, driver_key FROM dim_driver "
                    f"WHERE driver_id IN ({placeholders}) AND is_current = TRUE",
                    dids
                )
                key_maps['driver'] = {row[0]: row[1] for row in cursor.fetchall()}

            # === DIM_VEHICLE (SCD Type 2) ===
            cursor.execute("SELECT COALESCE(MAX(vehicle_key), 0) FROM dim_vehicle")
            next_vehicle_key = int(cursor.fetchone()[0]) + 1

            vehicles = df[['vehicle_id','license_plate','vehicle_type','capacity_kg',
                           'fuel_type','acquisition_date','age_months','vehicle_status','last_maintenance_date']].drop_duplicates(subset=['vehicle_id'])
            for _, row in vehicles.iterrows():
                cursor.execute("""
                UPDATE dim_vehicle
                SET valid_to = CURRENT_DATE() - 1, is_current = FALSE
                WHERE vehicle_id = %s AND is_current = TRUE
                    AND (status <> %s OR capacity_kg <> %s OR fuel_type <> %s)
                """, (int(row['vehicle_id']), row['vehicle_status'], row['capacity_kg'], row['fuel_type']))
            
                cursor.execute("""
                MERGE INTO dim_vehicle t
                USING (SELECT %s AS vehicle_id) s
                    ON t.vehicle_id = s.vehicle_id AND t.is_current = TRUE
                WHEN NOT MATCHED THEN INSERT (
                        vehicle_key, vehicle_id, license_plate, vehicle_type, capacity_kg,
                        fuel_type, acquisition_date, age_months, status,
                        last_maintenance_date, valid_from, valid_to, is_current
                    )
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,CURRENT_DATE(),'9999-12-31',TRUE)
                 """, (
                     int(row['vehicle_id']),
                     next_vehicle_key, int(row['vehicle_id']), row['license_plate'], row['vehicle_type'],
                     float(row['capacity_kg']) if pd.notna(row['capacity_kg']) else None,
                     row['fuel_type'],
                     pd.to_datetime(row['acquisition_date']).date() if pd.notna(row['acquisition_date']) else None,
                     int(row['age_months']) if pd.notna(row['age_months']) else 0,
                     row['vehicle_status'],
                     pd.to_datetime(row['last_maintenance_date']).date() if pd.notna(row['last_maintenance_date']) else None
                 ))
                next_vehicle_key += 1

            vids = [int(v) for v in vehicles['vehicle_id'].unique()]
            if vids:
                placeholders = ','.join(['%s'] * len(vids))
                cursor.execute(
                    f"SELECT vehicle_id, vehicle_key FROM dim_vehicle "
                    f"WHERE vehicle_id IN ({placeholders}) AND is_current = TRUE",
                    vids
                )
                key_maps['vehicle'] = {row[0]: row[1] for row in cursor.fetchall()}

            # --- dim_route ---
            cursor.execute("SELECT COALESCE(MAX(route_key), 0) FROM dim_route")
            next_route_key = int(cursor.fetchone()[0]) + 1

            routes = df[['route_id', 'route_code', 'origin_city', 'destination_city',
                        'distance_km', 'estimated_duration_hours',
                        'toll_cost']].drop_duplicates('route_id')

            for _, row in routes.iterrows():
                dist = float(row['distance_km']) if pd.notna(row['distance_km']) else 0
                difficulty = 'Fácil' if dist < 50 else ('Medio' if dist < 200 else 'Difícil')
                route_type = 'Urbana' if dist < 30 else ('Interurbana' if dist < 300 else 'Rural')

                cursor.execute("""
                MERGE INTO dim_route t
                USING (SELECT %s AS route_id) s ON t.route_id = s.route_id
                WHEN NOT MATCHED THEN INSERT (
                    route_key, route_id, route_code, origin_city, destination_city,
                    distance_km, estimated_duration_hours, toll_cost,
                    difficulty_level, route_type
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, (
                    int(row['route_id']),
                    next_route_key, int(row['route_id']),
                    row['route_code'], row['origin_city'], row['destination_city'],
                    dist,
                    float(row['estimated_duration_hours']) if pd.notna(row['estimated_duration_hours']) else None,
                    float(row['toll_cost']) if pd.notna(row['toll_cost']) else 0,
                    difficulty, route_type
                ))
                next_route_key += 1

            rids = [int(r) for r in routes['route_id'].unique()]
            if rids:
                placeholders = ','.join(['%s'] * len(rids))
                cursor.execute(
                    f"SELECT route_id, route_key FROM dim_route WHERE route_id IN ({placeholders})",
                    rids
                )
                key_maps['route'] = {row[0]: row[1] for row in cursor.fetchall()}
            
            self.sf_conn.commit()
            logging.info(" Dimensiones actualizadas")
            return key_maps
            
        except Exception as e:
            import sys
            _, _, tb = sys.exc_info()
            archivo, linea = "?", "?"
            while tb:
                co_filename = tb.tb_frame.f_code.co_filename
                if "AVANCE3.py" in co_filename:
                    archivo = co_filename
                    linea = tb.tb_lineno
                tb = tb.tb_next
            logging.error(f" Error cargando dimensiones ({archivo} línea {linea}): {type(e).__name__}: {e}")
            self.sf_conn.rollback()
            self.metrics['errors'] += 1
            return key_maps
    
    def load_facts(self, df: pd.DataFrame, key_maps: Dict[str, Dict] = None):
        """Cargar hechos en Snowflake"""
        logging.info(" Cargando tabla de hechos...")
        
        cursor = self.sf_conn.cursor()
        key_maps = key_maps or {'customer': {}, 'driver': {}, 'vehicle': {}, 'route': {}}
        
        try:
            # Preparar datos para inserción
            fact_data = []
            for _, row in df.iterrows():
                sched_dt = pd.to_datetime(row['scheduled_datetime'])
                deliv_dt = pd.to_datetime(row['delivered_datetime'])
                date_key = int(sched_dt.strftime('%Y%m%d'))
                scheduled_time_key = int(sched_dt.hour) * 100
                delivered_time_key = int(deliv_dt.hour) * 100
                
                fact_data.append((
                    date_key,
                    scheduled_time_key,
                    delivered_time_key,
                    key_maps['vehicle'].get(int(row['vehicle_id'])),
                    key_maps['driver'].get(int(row['driver_id'])),
                    key_maps['route'].get(int(row['route_id'])),
                    key_maps['customer'].get(row['customer_name']),
                    int(row['delivery_id']),
                    int(row['trip_id']),
                    row['tracking_number'],
                    float(row['package_weight_kg']),
                    float(row['distance_km']) if pd.notna(row['distance_km']) else None,
                    float(row['fuel_consumed_liters']) if pd.notna(row['fuel_consumed_liters']) else None,
                    float(row['delivery_time_minutes']),
                    float(row['delay_minutes']),
                    float(row['deliveries_per_hour']),
                    float(row['fuel_efficiency_km_per_liter']),
                    float(row['cost_per_delivery']),
                    float(row['revenue_per_delivery']),
                    bool(row['is_on_time']),
                    False,  # is_damaged
                    bool(row['recipient_signature']) if pd.notna(row['recipient_signature']) else False,
                    row['delivery_status'],
                    self.batch_id
                ))
            
            # Insertar en batch
            cursor.executemany("""
                INSERT INTO fact_deliveries (
                    date_key, scheduled_time_key, delivered_time_key,
                    vehicle_key, driver_key, route_key, customer_key,
                    delivery_id, trip_id, tracking_number,
                    package_weight_kg, distance_km, fuel_consumed_liters,
                    delivery_time_minutes, delay_minutes, deliveries_per_hour,
                    fuel_efficiency_km_per_liter, cost_per_delivery, revenue_per_delivery,
                    is_on_time, is_damaged, has_signature, delivery_status,
                    etl_batch_id
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, fact_data)


            fact_staging = ["|".join(row.fillna("").astype(str)) for _, row in df.iterrows()]
            if fact_staging:
                placeholders = ",".join(["(%s)"] * len(fact_staging))
                cursor.execute(
                    f"INSERT INTO staging_daily_load (raw_data) "
                    f"SELECT TO_VARIANT(column1) FROM VALUES {placeholders}",
                    fact_staging,
                )
            self.sf_conn.commit()
            self.metrics['records_loaded'] = len(fact_data)
            logging.info(f" Cargados {len(fact_data)} registros en fact_deliveries")
            
        except Exception as e:
            logging.error(f" Error cargando hechos: {e}")
            self.sf_conn.rollback()
            self.metrics['errors'] += 1
    
    def run_etl(self):
        """Ejecutar pipeline ETL completo"""
        start_time = datetime.now()
        logging.info(f" Iniciando ETL - Batch ID: {self.batch_id}")
        
        try:
            # Conectar
            if not self.connect_databases():
                return
            
            # ETL
            df = self.extract_daily_data()
            if not df.empty:
                df_transformed = self.transform_data(df)
                if not df_transformed.empty:
                    key_maps = self.load_dimensions(df_transformed)
                    self.load_facts(df_transformed, key_maps)
            
            # Calcular totales para reportes
            self._calculate_daily_totals()
            
            # Cerrar conexiones
            self.close_connections()
            
            # Log final
            duration = (datetime.now() - start_time).total_seconds()
            logging.info(f" ETL completado en {duration:.2f} segundos")
            logging.info(f" Métricas: {json.dumps(self.metrics, indent=2)}")
            
        except Exception as e:
            logging.error(f" Error fatal en ETL: {e}")
            self.metrics['errors'] += 1
            self.close_connections()
    
    def _calculate_daily_totals(self):
        """Pre-calcular totales para reportes rápidos"""
        cursor = self.sf_conn.cursor()
        
        try:
            # Crear tabla de totales si no existe
            cursor.execute("""
                
CREATE TABLE IF NOT EXISTS daily_totals (
    total_date DATE,
    total_deliveries INT,
    avg_delivery_time DECIMAL(10,2),
    avg_fuel_efficiency DECIMAL(10,2),
    total_revenue DECIMAL(20,2),
    etl_batch_id INT,
    load_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
""")
            
            # Insertar totales del día
            cursor.execute("""
INSERT INTO daily_totals (total_date, total_deliveries, avg_delivery_time,
                          avg_fuel_efficiency, total_revenue, etl_batch_id)
SELECT CURRENT_DATE,
       COUNT(*),
       AVG(delivery_time_minutes),
       AVG(fuel_efficiency_km_per_liter),
       SUM(revenue_per_delivery),
       %s
FROM fact_deliveries
WHERE etl_batch_id = %s;
""", (self.batch_id, self.batch_id))
      
            self.sf_conn.commit()
            logging.info(" Totales diarios calculados")
            
        except Exception as e:
            logging.error(f" Error calculando totales: {e}")
    
    def close_connections(self):
        """Cerrar conexiones a bases de datos"""
        if self.pg_conn:
            self.pg_conn.close()
        if self.sf_conn:
            self.sf_conn.close()
        logging.info(" Conexiones cerradas")

def job():
    """Función para programar con schedule"""
    etl = FleetLogixETL()
    etl.run_etl()

def main():
    """Función principal - Automatización diaria"""
    logging.info(" Pipeline ETL FleetLogix iniciado")
    
    # Programar ejecución diaria a las 2:00 AM
    schedule.every().day.at("02:00").do(job)
    
    logging.info(" ETL programado para ejecutarse diariamente a las 2:00 AM")
    logging.info("Presiona Ctrl+C para detener")
    
    # Ejecutar una vez al inicio (para pruebas)
    job()
    
    # Loop infinito esperando la hora programada
    while True:
        schedule.run_pending()
        time.sleep(60)  # Verificar cada minuto

if __name__ == "__main__":
    main()