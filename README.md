# Resumen

Este proyecto implementa un pipeline de datos para procesar información de viajes (TLC Yellow Taxi en formato Parquet) con dos rutas complementarias:

- Camino HOT (operacional): mantiene el último estado por vehículo en Redis para consultas rápidas y baja latencia. Ideal para APIs o dashboards en tiempo real.
- Camino COLD (analítico): almacena el histórico completo en ClickHouse, optimizado para análisis OLAP, agregaciones masivas y consultas SQL eficientes.

La mensajería central se gestiona con Redis Streams, permitiendo que un solo evento sea consumido por ambos caminos (HOT y COLD) mediante grupos de consumidores, confirmaciones (ACK) y fan-out.

> ![alt text](assets\Diagrama.png)

# Requisitos

- Python 3.10+ y entorno virtual (venv)
- Docker (para Redis y ClickHouse)
- Datos: Parquet TLC Yellow Taxi (data/yellow_tripdata_2025-01.parquet)

# Instrucciones de Uso:

> Levantar infraestructura con Docker Compose:
>
> ```
> docker-compose up -d
> ```
>
> Activar entorno virtual y dependencias
>
> ```
> .\.venv\Scripts\activate
> ```
>
> Instalar Dependencias
>
> ```
> pip install -r requirements.txt
> ```
>
> Crear DB y tabla en ClickHouse (si no existe):
>
> ```
> python scripts\create_clickhouse_schema.py
> ```
>
> Ejecutar pipeline en modo live:
>
> ```
> python -m app.pipeline
> ```

# Flexibilidad Tecnológica

Este proyecto no depende de un stack rígido como Kafka o Druid. La arquitectura se diseñó para cumplir dos casos de uso distintos:
el pipeline esta diseñado para poder cambiar Redis por Kafka o ClickHouse por BigQuery sin romper la arquitectura.

- **Operacional (HOT)**: para este caso solo necesitamos el estado actual por vehiculo, esto debe ser con baja latencia.
  es necesario que las consultas sean Rapidas o practicamente inmediatas.

- **Analítico (COLD)**: histórico completo para agregaciones y análisis OLAP.  
   ClickHouse ofrece almacenamiento columnar, partición por fecha y consultas SQL eficientes.

**¿Por qué estas herramientas?**

- **Redis**: Redis Streams cubre fan-out y replay sin complejidad extra.
- **ClickHouse**: diseñado para cargas masivas y consultas analíticas en tiempo real.
- **Python**: Es flexible para ETL, integración con librerías (pandas, redis, clickhouse-driver).

**Escalabilidad**

- Si el volumen de eventos crece exponencialmente, podemos reemplazar Redis Streams por Kafka sin romper la lógica.
- Si necesitamos analitica distribuida, podriamos migrar a cluster o BigQuery/Snowflake.
- En el Hot podriamos repartir la carga con multiples consumidores, un ejemplo seria que hubiera una flota de buses hariamos un consumidor para buses especificamente.

# Consultas de Demostración:

> Desde otra terminal podemos ejecutar los siguientes Scrpits:
>
> para validar que el stream esta corriendo:
>
> ```
> python scripts\check_stream.py
> ```
>
> HOT (último viaje):
>
> ```
> python scripts\check_last.py
> ```
>
> COLD (ClickHouse):
>
> ```
> curl "http://localhost:8123/?query=SELECT%20count()%20FROM%20gps.trips"
> ```
>
> Tambien podemos acceder a la BD :
>
> ```
> docker exec -it clickhouse clickhouse-client
> ```
>
> Querys sencillos par pruebas
>
> ```
> SELECT pickup_date, avg(trip_distance) AS mi, avg(trip_distance*1.6) AS km
> FROM gps.trips GROUP BY pickup_date ORDER BY pickup_date;
> ```
>
> ```
> SELECT
>    vehicle_id,
>    pickup_ts,
>    dropoff_ts,
>    pu_location_id,
>    do_location_id,
>    trip_distance,
>    total_amount
> FROM gps.trips
> LIMIT 5;
> ```

# Gracias
