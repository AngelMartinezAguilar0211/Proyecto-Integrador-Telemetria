# Plataforma de Telemetría y Uso para un Servicio de Videollamadas

Este repositorio contiene la implementación del **Proyecto Integrador** de la Plataforma de Telemetría y Uso para un Servicio de Videollamadas. El sistema utiliza una arquitectura de base de datos híbrida (SQLite + DuckDB) para optimizar el rendimiento de las consultas y garantizar el aislamiento multi-tenant y la resiliencia en la ingesta.

---

## Requisitos Previos

- Docker v20+
- Docker Compose v2.0+
- Python 3.11+ (opcional, para desarrollo local sin Docker)

---

## Cómo Iniciar el Sistema

Antes de iniciar el sistema por primera vez, asegúrese de que los archivos Parquet históricos (`sesiones.parquet` y `eventos_calidad.parquet`) se encuentren dentro del directorio `source_data/` en la raíz de este proyecto.

Para construir e iniciar todos los servicios del proyecto de forma automatizada, ejecute:

```bash
docker compose up --build
```


Este comando realizará las siguientes tareas de forma secuencial:
1. **Contenedor `setup`:** Construirá la base de datos de SQLite (`sessions.db`) y la de DuckDB (`telemetry.db`), ingiriendo los archivos Parquet históricos e indexándolos de forma eficiente y con control de idempotencia.
2. **Contenedor `api`:** Arrancará el servicio FastAPI una vez que la base de datos se haya inicializado por completo.

---

## Endpoints de la API

La API expone los siguientes endpoints. Para todas las llamadas de datos, es mandatorio proveer la cabecera `X-Organization-ID` que identifica al tenant:

### 1. Estado de Salud (`GET /health`)
Verifica la conectividad activa de los motores de base de datos, el número de peticiones activas simultáneas, las métricas del caché en memoria y el tiempo de actividad.
```bash
curl -X GET http://127.0.0.1:8000/health
```

### 2. Monitoreo en Tiempo Real (`GET /analytics/active-rooms`)
Devuelve la calidad actual (últimos 5 minutos de eventos) de las salas de videollamada activas del tenant llamador.
```bash
curl -X GET http://127.0.0.1:8000/analytics/active-rooms \
  -H "X-Organization-ID: ORG-01"
```

### 3. Reconstrucción Histórica de Sala (`GET /rooms/{room_id}/history`)
Reconstruye el historial cronológico de calidad para una sala específica en un rango de tiempo.
```bash
curl -X GET "http://127.0.0.1:8000/rooms/778a4aa1-e494-4796-ab25-d561da032a1f/history?start_time=2026-04-11T19:50:00Z&end_time=2026-04-11T20:40:00Z" \
  -H "X-Organization-ID: ORG-01"
```


### 4. Uso Mensual de Facturación (`GET /analytics/monthly-usage`)
Muestra métricas precisas (minutos de llamada, salas abiertas, picos de participantes) agrupadas por mes para fines de auditoría y facturación.
```bash
curl -X GET http://127.0.0.1:8000/analytics/monthly-usage \
  -H "X-Organization-ID: ORG-01"
```

### 5. Ingesta de Lotes de Transacciones (`POST /transactions/batch`)
Permite insertar lotes pequeños de hasta 500 registros con validaciones estrictas y control de duplicados.
```bash
curl -X POST http://127.0.0.1:8000/transactions/batch \
  -H "X-Organization-ID: ORG-01" \
  -H "Content-Type: application/json" \
  -d '[
    {
      "room_id": "c93a581b-3cd5-4d35-badd-0fb68984445d",
      "org_id": "ORG-01",
      "timestamp": "2026-04-27T23:50:00Z",
      "participant_count": 5,
      "jitter_ms": 1.2,
      "packet_loss_pct": 0.05,
      "bitrate_kbps": 1200,
      "connection_state": "stable"
    }
  ]'
```

### 6. Pipeline de Ingesta ETL de Archivos (`POST /pipeline/ingest`)
Permite subir archivos CSV o JSONL de telemetría. Procesa la ingesta en streaming (sin cargar en memoria el archivo completo), valida, descarta registros duplicados, mueve registros inválidos a cuarentena y actualiza la base de datos de DuckDB.
```bash
curl -X POST http://127.0.0.1:8000/pipeline/ingest \
  -H "X-Organization-ID: ORG-01" \
  -F "file=@./source_data/eventos_nuevos.jsonl"
```


---

## Ejecución de Pruebas Automatizadas

El proyecto incluye una suite de pruebas estructurada que valida el happy path de la API, SLAs de latencia (p95), el pipeline ETL, la idempotencia de datos, y el aislamiento multi-tenant estricto.

Para ejecutar las pruebas en desarrollo local (con el entorno virtual activo):

```bash
pytest -v
```
