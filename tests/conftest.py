import os
import sys
import pytest
from datetime import datetime, timedelta, timezone

# Add parent directory to path to import app and pipeline
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Set test environment database variables before importing app modules
test_db_dir = None

@pytest.fixture(scope="session", autouse=True)
def configure_test_environment(tmp_path_factory):
    global test_db_dir
    test_db_dir = tmp_path_factory.mktemp("test_data")
    
    # Overwrite environment variables for database isolation
    os.environ["SQLITE_DB_PATH"] = str(test_db_dir / "sessions_test.db")
    os.environ["DUCKDB_DB_PATH"] = str(test_db_dir / "telemetry_test.db")
    os.environ["TEMP_DIR"] = str(test_db_dir / "temp_test")
    
    yield
    
    # Cleanup after test session
    import shutil
    if os.path.exists(str(test_db_dir)):
        shutil.rmtree(str(test_db_dir), ignore_errors=True)

@pytest.fixture(scope="session")
def seed_test_databases():
    """
    Seeds SQLite and DuckDB test databases with standard mock entries.
    """
    # Import inside the fixture to ensure environment variables are already set
    from app.db import DatabaseManager
    import sqlite3
    import duckdb

    # 1. Initialize schemas
    # SQLite
    conn = DatabaseManager.get_sqlite_conn()
    cursor = conn.cursor()
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS sessions (
        room_id TEXT PRIMARY KEY,
        org_id TEXT NOT NULL,
        started_at TEXT NOT NULL,
        ended_at TEXT NOT NULL,
        duration_minutes REAL NOT NULL,
        host_user_id TEXT NOT NULL,
        max_participants INTEGER NOT NULL,
        plan_type TEXT NOT NULL,
        country TEXT NOT NULL
    );
    """)
    conn.commit()
    
    # DuckDB
    d_cursor = DatabaseManager.get_duckdb_cursor()
    d_cursor.execute("""
    CREATE TABLE IF NOT EXISTS telemetry (
        room_id VARCHAR,
        org_id VARCHAR,
        timestamp TIMESTAMP,
        participant_count BIGINT,
        jitter_ms DOUBLE,
        packet_loss_pct DOUBLE,
        bitrate_kbps BIGINT,
        connection_state VARCHAR
    );
    """)

    # 2. Seed mock data
    # Timestamps (relative to now)
    now = datetime.now(timezone.utc)
    ts_room1_start = (now - timedelta(hours=2)).strftime('%Y-%m-%dT%H:%M:%S%z')
    ts_room1_end = (now - timedelta(hours=1)).strftime('%Y-%m-%dT%H:%M:%S%z')
    
    ts_room2_start = (now - timedelta(days=1)).strftime('%Y-%m-%dT%H:%M:%S%z')
    ts_room2_end = (now - timedelta(days=1, hours=23)).strftime('%Y-%m-%dT%H:%M:%S%z')

    # SQLite rows
    cursor.execute("""
    INSERT OR REPLACE INTO sessions VALUES 
    ('room-01-org-01', 'ORG-01', ?, ?, 60.0, 'USR-ORG-01-0001', 10, 'enterprise', 'MX'),
    ('room-02-org-02', 'ORG-02', ?, ?, 60.0, 'USR-ORG-02-0001', 5, 'starter', 'CO')
    """, [ts_room1_start, ts_room1_end, ts_room2_start, ts_room2_end])
    conn.commit()
    conn.close()

    # DuckDB rows (telemetry events)
    d_cursor.execute("BEGIN TRANSACTION")
    # Clean previous telemetry
    d_cursor.execute("DELETE FROM telemetry")
    
    # We load standard events. One event for room-01 is very recent (active)
    # One event for room-02 is old (inactive)
    recent_ts = now - timedelta(minutes=2)
    old_ts = now - timedelta(days=1)
    
    # We use naive datetime matching DuckDB storage
    d_cursor.execute("""
    INSERT INTO telemetry VALUES 
    ('room-01-org-01', 'ORG-01', ?, 5, 2.5, 0.05, 1200, 'stable'),
    ('room-02-org-02', 'ORG-02', ?, 2, 8.1, 1.25, 800, 'degraded')
    """, [recent_ts.replace(tzinfo=None), old_ts.replace(tzinfo=None)])
    d_cursor.execute("COMMIT")
    
    # Add indexes for tests
    d_cursor.execute("CREATE INDEX IF NOT EXISTS idx_telemetry_org_ts ON telemetry (org_id, timestamp DESC);")
    d_cursor.execute("CREATE INDEX IF NOT EXISTS idx_telemetry_room_ts ON telemetry (room_id, timestamp);")

@pytest.fixture
def client(seed_test_databases):
    from fastapi.testclient import TestClient
    from app.main import app
    from app.cache import cache
    
    # Clear cache before each test to ensure test isolation
    cache.clear()
    
    with TestClient(app) as test_client:
        yield test_client
