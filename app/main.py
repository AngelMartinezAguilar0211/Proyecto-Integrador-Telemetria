import os
import time
import logging
import uuid
import re
from typing import List, Optional
from contextlib import asynccontextmanager
import threading
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, Header, HTTPException, Depends, Request, UploadFile, File, status
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError

from app.db import DatabaseManager
from app.models import TelemetryEventModel, SessionModel
from app.cache import cache
from app.logging_config import setup_json_logging
from pipeline.orchestration import run_pipeline_on_file
from pipeline.load import load_events_to_duckdb

# Track application start time for uptime
START_TIME = time.time()

# Thread-safe request counter
active_requests = 0
active_requests_lock = threading.Lock()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Setup JSON logging
    setup_json_logging()
    logging.info("Starting up Video Call Telemetry and Usage API...")
    
    # Pre-warm databases
    try:
        # Warmup SQLite
        conn = DatabaseManager.get_sqlite_conn()
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM sessions")
        sessions_count = cursor.fetchone()[0]
        conn.close()
        
        # Warmup DuckDB
        d_cursor = DatabaseManager.get_duckdb_cursor()
        d_cursor.execute("SELECT COUNT(*) FROM telemetry")
        telemetry_count = d_cursor.fetchone()[0]
        
        logging.info(
            f"Databases pre-warmed successfully. "
            f"SQLite Sessions: {sessions_count}, DuckDB Telemetry: {telemetry_count}"
        )
    except Exception as e:
        logging.error(f"Error pre-warming databases: {e}")
        
    yield
    
    # Shutdown
    logging.info("Shutting down API and closing connections...")
    DatabaseManager.close_all()

app = FastAPI(lifespan=lifespan)

# HTTP Middleware to track concurrent active requests
@app.middleware("http")
async def track_active_requests(request: Request, call_next):
    global active_requests
    with active_requests_lock:
        active_requests += 1
    try:
        response = await call_next(request)
        return response
    finally:
        with active_requests_lock:
            active_requests -= 1

# Custom Exception Handler for strict 422 validations
@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    errors = []
    for err in exc.errors():
        loc = " -> ".join(str(l) for l in err.get("loc", []))
        msg = err.get("msg", "Validation error")
        errors.append(f"{loc}: {msg}")
    
    logging.warning(f"Validation failed for request: {errors}")
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        content={"detail": "Validation error", "errors": errors}
    )

# Regular expression to validate X-Organization-ID
ORG_ID_REGEX = re.compile(r"^ORG-\d+$")

def verify_tenant(x_organization_id: Optional[str] = Header(None)) -> str:
    """
    Dependency to verify that the request includes a valid X-Organization-ID header.
    Prevents any unauthorized tenant access.
    """
    if not x_organization_id:
        logging.warning("Request missing X-Organization-ID header.")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Missing required X-Organization-ID header."
        )
    if not ORG_ID_REGEX.match(x_organization_id):
        logging.warning(f"Invalid X-Organization-ID header value: '{x_organization_id}'")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid X-Organization-ID header format. Must be ORG-<number>."
        )
    return x_organization_id

@app.get("/health")
def get_health():
    """
    Unified health check monitoring both SQLite, DuckDB, active request tracking,
    caching metrics, and container uptime.
    """
    sqlite_ok = False
    duckdb_ok = False
    
    # Check SQLite
    try:
        conn = DatabaseManager.get_sqlite_conn()
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        if cursor.fetchone()[0] == 1:
            sqlite_ok = True
        conn.close()
    except Exception as e:
        logging.error(f"Health check failed for SQLite: {e}")

    # Check DuckDB
    try:
        d_cursor = DatabaseManager.get_duckdb_cursor()
        d_cursor.execute("SELECT 1")
        if d_cursor.fetchone()[0] == 1:
            duckdb_ok = True
    except Exception as e:
        logging.error(f"Health check failed for DuckDB: {e}")

    uptime_seconds = time.time() - START_TIME
    
    health_status = "healthy" if (sqlite_ok and duckdb_ok) else "degraded"
    status_code = status.HTTP_200_OK if health_status == "healthy" else status.HTTP_503_SERVICE_UNAVAILABLE

    return JSONResponse(
        status_code=status_code,
        content={
            "status": health_status,
            "databases": {
                "sqlite": "connected" if sqlite_ok else "disconnected",
                "duckdb": "connected" if duckdb_ok else "disconnected"
            },
            "cache": cache.metrics,
            "connections_active": active_requests,
            "uptime_seconds": int(uptime_seconds)
        }
    )

@app.get("/analytics/active-rooms")
def get_active_rooms(org_id: str = Depends(verify_tenant)):
    """
    Retrieves the quality status of active rooms for the calling tenant.
    'Active' is defined dynamically: rooms having telemetry events within the last 5 minutes
    of the absolute maximum timestamp recorded in telemetry database.
    """
    cache_key = f"analytics:{org_id}:active_rooms"
    cached = cache.get(cache_key)
    if cached is not None:
        return cached

    cursor = DatabaseManager.get_duckdb_cursor()
    
    # First, find the absolute latest event timestamp in the telemetry table
    cursor.execute("SELECT MAX(timestamp) FROM telemetry")
    max_ts_row = cursor.fetchone()
    
    if not max_ts_row or not max_ts_row[0]:
        return {"active_rooms": []}
        
    max_ts = max_ts_row[0]
    # Calculate cutoff: 5 minutes prior to the latest timestamp in DB
    cutoff_ts = max_ts - timedelta(minutes=5)
    
    # Retrieve the latest telemetry event per active room for this organization
    cursor.execute("""
        SELECT room_id,
               arg_max(timestamp, timestamp) as last_seen,
               arg_max(participant_count, timestamp) as participant_count,
               arg_max(jitter_ms, timestamp) as jitter_ms,
               arg_max(packet_loss_pct, timestamp) as packet_loss_pct,
               arg_max(bitrate_kbps, timestamp) as bitrate_kbps,
               arg_max(connection_state, timestamp) as connection_state
        FROM telemetry
        WHERE org_id = ? AND timestamp >= ?
        GROUP BY room_id
        ORDER BY last_seen DESC
    """, [org_id, cutoff_ts])
    
    columns = [desc[0] for desc in cursor.description]
    results = []
    for row in cursor.fetchall():
        row_dict = dict(zip(columns, row))
        # Format datetimes
        if isinstance(row_dict["last_seen"], datetime):
            row_dict["last_seen"] = row_dict["last_seen"].replace(tzinfo=timezone.utc).isoformat()
        results.append(row_dict)
        
    # Cache active rooms for 10 seconds (near real-time freshness)
    cache.set(cache_key, {"active_rooms": results}, 10)
    return {"active_rooms": results}

@app.get("/rooms/{room_id}/history")
def get_room_history(
    room_id: str,
    start_time: Optional[str] = None,
    end_time: Optional[str] = None,
    org_id: str = Depends(verify_tenant)
):
    """
    Reconstructs the telemetry quality history for a specific room.
    Ensures strict tenant isolation by checking room ownership prior to returning data.
    """
    # 1. Enforce Tenant Isolation: Check if room belongs to this org_id
    # Check SQLite sessions first (billing source of truth)
    conn = DatabaseManager.get_sqlite_conn()
    cursor = conn.cursor()
    cursor.execute("SELECT org_id FROM sessions WHERE room_id = ?", [room_id])
    session_row = cursor.fetchone()
    conn.close()
    
    room_owner = None
    if session_row:
        room_owner = session_row["org_id"]
    else:
        # Fallback: check telemetry DB in case session row isn't written yet
        d_cursor = DatabaseManager.get_duckdb_cursor()
        d_cursor.execute("SELECT org_id FROM telemetry WHERE room_id = ? LIMIT 1", [room_id])
        telemetry_row = d_cursor.fetchone()
        if telemetry_row:
            room_owner = telemetry_row[0]
            
    # If the room does not exist or belongs to another tenant, return 404
    # (Security best practice: returning 404 doesn't leak room ID existence to attackers)
    if not room_owner or room_owner != org_id:
        logging.warning(f"Tenant isolation breach attempt: Org {org_id} requested room {room_id} owned by {room_owner}")
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Room not found or unauthorized access."
        )

    # 2. Check Cache
    cache_key = f"analytics:{org_id}:room:{room_id}:{start_time}:{end_time}"
    cached = cache.get(cache_key)
    if cached is not None:
        return cached

    # 3. Parse optional time filters
    parsed_start = None
    parsed_end = None
    
    try:
        if start_time:
            parsed_start = datetime.fromisoformat(start_time.replace("Z", "+00:00"))
        if end_time:
            parsed_end = datetime.fromisoformat(end_time.replace("Z", "+00:00"))
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid ISO datetime format for start_time or end_time."
        )

    # If no ranges are supplied, default to the entire telemetry range of this room
    d_cursor = DatabaseManager.get_duckdb_cursor()
    
    if parsed_start and parsed_end:
        d_cursor.execute("""
            SELECT timestamp, participant_count, jitter_ms, packet_loss_pct, bitrate_kbps, connection_state
            FROM telemetry
            WHERE room_id = ? AND timestamp BETWEEN ? AND ?
            ORDER BY timestamp ASC
        """, [room_id, parsed_start.replace(tzinfo=None), parsed_end.replace(tzinfo=None)])
    else:
        d_cursor.execute("""
            SELECT timestamp, participant_count, jitter_ms, packet_loss_pct, bitrate_kbps, connection_state
            FROM telemetry
            WHERE room_id = ?
            ORDER BY timestamp ASC
        """, [room_id])

    columns = [desc[0] for desc in d_cursor.description]
    history = []
    for row in d_cursor.fetchall():
        row_dict = dict(zip(columns, row))
        if isinstance(row_dict["timestamp"], datetime):
            row_dict["timestamp"] = row_dict["timestamp"].replace(tzinfo=timezone.utc).isoformat()
        history.append(row_dict)

    result = {"room_id": room_id, "org_id": org_id, "history": history}
    
    # Cache room history for 60 seconds
    cache.set(cache_key, result, 60)
    return result

@app.get("/analytics/monthly-usage")
def get_monthly_usage(org_id: str = Depends(verify_tenant)):
    """
    Returns exact billing monthly usage stats: minutes, rooms opened, peak participants.
    Queries SQLite database (billing source of truth).
    """
    cache_key = f"analytics:{org_id}:monthly_usage"
    cached = cache.get(cache_key)
    if cached is not None:
        return cached

    conn = DatabaseManager.get_sqlite_conn()
    cursor = conn.cursor()
    
    # Query monthly aggregates grouped by YYYY-MM
    cursor.execute("""
        SELECT substr(started_at, 1, 7) as month,
               ROUND(SUM(duration_minutes), 2) as total_minutes,
               COUNT(*) as total_rooms,
               MAX(max_participants) as peak_participants
        FROM sessions
        WHERE org_id = ?
        GROUP BY month
        ORDER BY month DESC;
    """, [org_id])

    
    results = [dict(row) for row in cursor.fetchall()]
    conn.close()

    result = {"org_id": org_id, "usage": results}
    # Cache monthly billing stats for 300 seconds (5 minutes)
    cache.set(cache_key, result, 300)
    return result

@app.post("/pipeline/ingest")
async def post_pipeline_ingest(
    file: UploadFile = File(...),
    org_id: str = Depends(verify_tenant)
):
    """
    Accepts CSV or JSONL upload. Streams ETL processing,
    logs results, quarantines anomalies, and invalidates tenant cache.
    """
    # Sanitize file name to prevent path traversal
    safe_filename = os.path.basename(file.filename)
    # Generate unique filename for temporary file
    temp_filename = f"ingest_{uuid.uuid4().hex}_{safe_filename}"
    
    temp_dir = os.getenv("TEMP_DIR", "/home/angel/PythonTich/tareas/ProyectoIntegrador/data/temp")
    os.makedirs(temp_dir, exist_ok=True)
    temp_path = os.path.join(temp_dir, temp_filename)
    
    try:
        # Save uploaded file chunk by chunk to prevent loading large files in RAM
        with open(temp_path, "wb") as f:
            while chunk := await file.read(8192):
                f.write(chunk)
                
        # Ingest using our streaming ETL pipeline
        report = run_pipeline_on_file(temp_path, tenant_org_id=org_id)
        
        # Invalidate all analytics caches for this organization
        cache.clear_prefix(f"analytics:{org_id}")
        
        return report
    except Exception as e:
        logging.error(f"In-pipeline ingestion failed: {e}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Ingestion pipeline failed: {str(e)}"
        )
    finally:
        # Guarantee removal of temporary file
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except Exception as cleanup_err:
                logging.error(f"Failed to delete temp file: {cleanup_err}")

@app.post("/transactions/batch")
def post_transactions_batch(
    batch: List[TelemetryEventModel],
    org_id: str = Depends(verify_tenant)
):
    """
    Bulk ingest up to 500 validated events.
    Checks org_id matches authenticated tenant to prevent multi-tenant data pollution.
    Returns metrics of loaded vs ignored records.
    """
    if len(batch) > 500:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Batch size exceeds maximum limit of 500 events."
        )

    # Multi-tenant pollution check: every record must belong to the caller org_id
    invalid_records = [i for i, event in enumerate(batch) if event.org_id != org_id]
    if invalid_records:
        logging.warning(
            f"Tenant {org_id} attempted to submit events containing another organization ID. "
            f"Mismatch indexes: {invalid_records}"
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Access forbidden: event org_id must match authenticated tenant header."
        )

    try:
        # Load events with DuckDB deduplication checks
        inserted, duplicates = load_events_to_duckdb(batch)
        
        # Invalidate organization cache prefix
        cache.clear_prefix(f"analytics:{org_id}")
        
        return {
            "inserted_records": inserted,
            "ignored_records": duplicates
        }
    except Exception as e:
        logging.error(f"Batch ingestion failed: {e}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Batch write failed: {str(e)}"
        )
