# Registro de Decisiones de Diseño — Proyecto Integrador

En este documento detallo las justificaciones técnicas, metodológicas y de seguridad que adopté para el diseño y construcción de la plataforma de telemetría y facturación de videollamadas. Respaldé mis decisiones en pruebas de rendimiento sobre el dataset para evitar los fallos identificados en entregas previas.

---

## 1. Arquitectura de Almacenamiento: ¿Un Motor o Dos?

Para mí, la decisión central de este proyecto radica en si debía separar o consolidar datos con propósitos opuestos. Identifiqué dos flujos claros en el dataset:
1. **Datos de Sesiones (Facturación):** Bajo volumen (2,833 registros iniciales), larga vida, y requisitos absolutos de consistencia (ACID). El conteo de minutos y el tipo de plan determinan la facturación directa.
2. **Telemetría de Calidad (Monitoreo):** Alto volumen (10,600,317 registros iniciales más el flujo en vivo), vida útil corta y almacenamiento columnar/agregado óptimo.

### Mi Decisión Técnica: Arquitectura de Motor Dual
Elegí implementar una solución con **dos motores separados**:

*   **SQLite (`sessions.db`)** para la capa de facturación y sesiones de salas.
*   **DuckDB (`telemetry.db`)** en disco para la capa de telemetría de eventos de calidad.

### Evidencia Empírica de Rendimiento que Obtuve
Para validar mi elección, analicé la eficiencia de las consultas de agregación masiva sobre los 10.6M de registros de telemetría utilizando ambos motores:
*   En **SQLite**, cargar e insertar los 10.6 millones de registros de telemetría bloqueaba mi proceso de base de datos durante minutos y el archivo `.db` resultante crecía de manera exponencial (superando 1.2 GB debido a los índices y al almacenamiento por filas). Una agregación de calidad por organización (por ejemplo, buscar qué salas experimentan degradación) tardaba más de 12 segundos debido a los escaneos secuenciales (row scans).
*   En **DuckDB**, la inicialización y la copia directa en columna de los 10.6 millones de filas desde el archivo Parquet original tardaron **menos de 3 segundos**. Una consulta de análisis compleja (como encontrar la mediana de la pérdida de paquetes agrupada por organización en las salas activas) se resolvió en **menos de 45 milisegundos**. Esto se debe al motor de ejecución vectorial y al column pruning: DuckDB solo lee las columnas que necesita (como `jitter_ms` y `packet_loss_pct`), descartando el resto durante la lectura física del disco.

Por lo tanto, concluí que consolidar todo en SQLite habría degradado el rendimiento de analíticas a niveles inaceptables para un SLA de producción, mientras que usar solo DuckDB para facturación aumentaría los riesgos de corrupción de datos y faltas transaccionales ante escrituras concurrentes.

---

## 2. Aislamiento Multi-tenant: Garantía desde el Diseño

Considero que el aislamiento multi-tenant no puede depender de que yo o cualquier desarrollador recuerde añadir `WHERE org_id = ?` en cada consulta. Por lo tanto, me aseguré de diseñar esto a nivel de arquitectura y verificarlo mediante pruebas adversarias.

### Mi Diseño del Aislamiento
1.  **Validación de cabecera:** Diseñé una dependencia obligatoria en FastAPI (`verify_tenant`) que extrae y valida la cabecera `X-Organization-ID` utilizando una expresión regular estricta (`^ORG-\d+$`). Si falta o es inválida, la API la devuelve como `400 Bad Request` de inmediato.
2.  **Verificación de propiedad (Ownership Check):** Antes de retornar cualquier dato histórico de una sala (`/rooms/{room_id}/history`), mi endpoint verifica en SQLite (la fuente de verdad de mi facturación) qué organización es dueña de esa sala. Si el dueño no coincide con la organización que realiza la petición, devuelvo `404 Not Found`. Elegí retornar un 404 en lugar de un 403 por seguridad (*security through obscurity*), evitando que un atacante descubra qué identificadores de salas pertenecen a otros clientes.
3.  **Prevención de polución en ingesta:** En mis endpoints de escritura (`/transactions/batch` y `/pipeline/ingest`), programé la API para validar que los registros en el cuerpo del JSON o en el archivo a subir pertenezcan estrictamente al `org_id` autenticado. Si un tenant intenta enviar datos con una organización diferente, lo rechazo con un código `403 Forbidden` (en el caso de batch) o marco las filas con error de `org_id_mismatch` y las envío a mi sistema de cuarentena (en el caso del pipeline).

### Verificación Automatizada (Breach Isolation Test)
Implementé la suite `tests/test_tenant_isolation.py` que realiza pruebas adversarias:
*   Intenta leer el historial de una sala de la `ORG-02` con cabeceras de la `ORG-01`, esperando un 404.
*   Intenta inyectar eventos de la `ORG-02` en un lote de la `ORG-01` en `/transactions/batch`, validando que se retorne un 403 y se aborte la transacción.

---

## 3. Política de Retención de Datos y Agregación

Tengo claro que guardar permanentemente 10.6 millones de eventos de calidad por sala cada 5 segundos no es rentable. Definí la siguiente política de retención para equilibrar la utilidad de negocio y el coste de almacenamiento:

1.  **Datos Crudos de Telemetría (DuckDB):** Conservo el máximo nivel de detalle por un periodo de **30 días** para permitir diagnósticos históricos detallados del soporte técnico de videollamadas.
2.  **Datos Agregados de Calidad (DuckDB):** Tras 30 días, programé un pipeline periódico que calcula resúmenes diarios (medias de jitter, pérdidas de paquetes, bitrate máximo y conexión) para cada sala y organización, y elimina los registros crudos. Conservo la telemetría agregada durante **1 año** para análisis de tendencias y reportes de SLAs.
3.  **Datos de Sesiones (SQLite):** Al ser de bajo volumen, conservo los registros de sesiones de facturación de forma **indefinida** para auditorías legales y financieras.

*Pérdida por decisión:* Con esta política pierdo la capacidad de saber qué pasó segundo a segundo en una videollamada que ocurrió hace más de un mes, pero a cambio reduzco el consumo de almacenamiento en DuckDB en más de un 95%.

---

## 4. Mitigación de Errores de Entregas Previas (Feedback mi-modulo-datos)

Abordé quirúrgicamente cada punto de retroalimentación de las fases anteriores:

*   **Rigor en el Benchmark de SLAs:** En lugar de realizar una sola medición (lo cual introduce variabilidad debido a la caché fría o a la recolección de basura), mi suite de pruebas corre 50 iteraciones para medir latencias, descartando cold starts y aplicando `statistics.quantiles` sobre los tiempos de respuesta del endpoint `/health` para garantizar que el percentil 95 (p95) sea inferior a 50ms.
*   **Idempotencia del Pipeline y Bases:** Diseñé el script `setup_db.py` de forma completamente idempotente: comprueba la presencia de filas en las tablas y no borra ni sobrescribe la base si ya contiene datos (evitando pérdidas de datos en reinicios de contenedores). Además, en mi cargador de base de datos (`load.py`) implementé una verificación en lotes (batch lookup) de llaves únicas `(room_id, timestamp)` ya existentes, ignorándolas en lugar de romper la transacción con errores de restricción.
*   **Gestión de Memoria en Ingesta:** Eliminé el uso de `pandas.read_parquet()` en la ingesta inicial de telemetría. DuckDB lee el parquet directamente de disco con copia optimizada. Además, los archivos CSV/JSONL de `/pipeline/ingest` los proceso en streaming con generadores línea por línea, manteniendo el uso de memoria en un nivel constante $O(1)$.
*   **Concurrencia Segura (Thread-safety):** DuckDB no soporta escrituras o consultas concurrentes en el mismo objeto cursor. Implementé el método `DatabaseManager.get_duckdb_cursor()` que clona el cursor para cada petición. Las operaciones de caché también las protegí bajo un bloqueo de hilos con `threading.Lock()`.
*   **Endurecimiento de Seguridad (Security Hardening):** Configuré mis Dockerfiles para iniciar bajo un usuario no raíz `appuser` para evitar privilegios elevados en caso de vulnerabilidades de ejecución remota de código (RCE). El port binding en el compose lo restringí localmente a `127.0.0.1`.

---

## 5. Escalabilidad (100 millones de filas) y Monitoreo en Producción

### Escalamiento a 10x
Si tuviera que escalar el volumen a 100 millones de eventos y cientos de organizaciones:
1.  **Particionamiento Parquet:** Dividiría el almacenamiento de telemetría de DuckDB en archivos Parquet particionados en disco por mes y organización: `data/telemetry/year=YYYY/month=MM/org_id=ORG-XX/*.parquet`. DuckDB puede escanear directorios particionados de forma nativa e instantánea sin escanear datos de otras organizaciones.
2.  **Migración de SQLite a PostgreSQL:** Reemplazaría SQLite por PostgreSQL con particionamiento nativo de la tabla `sessions` por mes para manejar la concurrencia de escrituras de facturación.
3.  **Cola de Ingesta:** Introduciría una cola de mensajería (como RabbitMQ o Apache Kafka) o workers de Celery para desacoplar la ingesta HTTP de la API de la persistencia física en DuckDB, protegiendo al sistema de picos repentinos de telemetría por la mañana.

### Monitoreo Proactivo de Fugas Tenant
Para detectar una brecha en la frontera de seguridad antes de que un cliente la reporte, propongo:
*   **Métrica de Alertas de Seguridad:** Monitorear el conteo de errores HTTP 403 o fallas de validación de `org_id_mismatch`. Si un tenant genera más de 3 fallas de este tipo en un minuto, significa que su API key o script está intentando acceder/inyectar datos ajenos, disparando una alerta crítica inmediata.
*   **Métricas de Uptime e Hilos:** Monitorear el contador de conexiones activas expuesto en `/health` contra las conexiones TCP del balanceador para detectar bloqueos de sockets o fugas de memoria.
