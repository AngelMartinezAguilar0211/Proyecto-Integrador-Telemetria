import os
import sys
import pandas as pd
import sqlite3
import duckdb

# Add current directory to path to allow importing app modules
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from app.db import DatabaseManager

SQLITE_DB_PATH = DatabaseManager.get_sqlite_path()
DUCKDB_DB_PATH = DatabaseManager.get_duckdb_path()

SESSIONS_PARQUET_PATH = os.getenv("SESSIONS_PARQUET_PATH", "/home/angel/PythonTich/guide/ProyectoIntegrador/sesiones.parquet")
TELEMETRY_PARQUET_PATH = os.getenv("TELEMETRY_PARQUET_PATH", "/home/angel/PythonTich/guide/ProyectoIntegrador/eventos_calidad.parquet")

def setup_sqlite():
    print(f"Setting up SQLite database at: {SQLITE_DB_PATH}")

    
    # Connect directly for setup
    conn = sqlite3.connect(SQLITE_DB_PATH)
    cursor = conn.cursor()
    
    # 1. Check idempotency: check if table exists and has rows
    try:
        cursor.execute("SELECT COUNT(*) FROM sessions")
        count = cursor.fetchone()[0]
        if count > 0:
            print(f"SQLite sessions table already seeded with {count} rows. Skipping seeding.")
            conn.close()
            return
    except sqlite3.OperationalError:
        # Table does not exist, proceed to create it
        pass

    # 2. Create schema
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

    # 3. Seed data
    print(f"Reading sessions Parquet from: {SESSIONS_PARQUET_PATH}")
    if not os.path.exists(SESSIONS_PARQUET_PATH):
        print(f"ERROR: Session Parquet file not found at: {SESSIONS_PARQUET_PATH}")
        sys.exit(1)

    df = pd.read_parquet(SESSIONS_PARQUET_PATH)
    
    # Clean and localize timestamps to timezone-aware UTC strings
    if df['started_at'].dt.tz is None:
        df['started_at'] = df['started_at'].dt.tz_localize('UTC')
    if df['ended_at'].dt.tz is None:
        df['ended_at'] = df['ended_at'].dt.tz_localize('UTC')
        
    df['started_at_str'] = df['started_at'].dt.strftime('%Y-%m-%dT%H:%M:%S%z')
    df['ended_at_str'] = df['ended_at'].dt.strftime('%Y-%m-%dT%H:%M:%S%z')

    print(f"Inserting {len(df)} sessions into SQLite...")
    records_to_insert = [
        (
            row['room_id'],
            row['org_id'],
            row['started_at_str'],
            row['ended_at_str'],
            float(row['duration_minutes']),
            row['host_user_id'],
            int(row['max_participants']),
            row['plan_type'],
            row['country']
        )
        for _, row in df.iterrows()
    ]
    
    cursor.execute("BEGIN TRANSACTION;")
    cursor.executemany("""
    INSERT OR IGNORE INTO sessions (
        room_id, org_id, started_at, ended_at, duration_minutes, host_user_id, max_participants, plan_type, country
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
    """, records_to_insert)
    conn.commit()
    
    # 4. Create indexes after data insertion for performance
    print("Creating SQLite indexes...")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_sessions_org_started ON sessions(org_id, started_at);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_sessions_room_org ON sessions(room_id, org_id);")
    conn.commit()
    
    print("SQLite setup complete.")
    conn.close()

def setup_duckdb():
    print(f"Setting up DuckDB database at: {DUCKDB_DB_PATH}")
    
    # Retrieve connection from DatabaseManager
    conn = DatabaseManager.get_duckdb_conn()
    cursor = conn.cursor()
    
    # 1. Check idempotency: check if table exists and has rows
    try:
        cursor.execute("SELECT COUNT(*) FROM telemetry")
        count = cursor.fetchone()[0]
        if count > 0:
            print(f"DuckDB telemetry table already seeded with {count} rows. Skipping seeding.")
            DatabaseManager.close_all()
            return
    except duckdb.CatalogException:
        # Table does not exist, proceed to create it
        pass

    # 2. Create schema
    cursor.execute("""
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

    # 3. Seed data
    print(f"Reading quality events Parquet from: {TELEMETRY_PARQUET_PATH}")
    if not os.path.exists(TELEMETRY_PARQUET_PATH):
        print(f"ERROR: Quality events Parquet file not found at: {TELEMETRY_PARQUET_PATH}")
        sys.exit(1)

    print("Seeding DuckDB telemetry (direct columnar copy from Parquet)...")
    # This reads directly from Parquet to DuckDB's internal storage, completely bypassing Python's memory heap
    cursor.execute(f"INSERT INTO telemetry SELECT * FROM read_parquet('{TELEMETRY_PARQUET_PATH}')")
    
    # 4. Create indexes after load for performance
    print("Creating DuckDB indexes...")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_telemetry_org_ts ON telemetry (org_id, timestamp DESC);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_telemetry_room_ts ON telemetry (room_id, timestamp);")
    
    cursor.execute("SELECT COUNT(*) FROM telemetry")
    total_rows = cursor.fetchone()[0]
    print(f"DuckDB setup complete. Total loaded rows: {total_rows}")
    
    DatabaseManager.close_all()

if __name__ == "__main__":
    print("--- Database Setup and Seeding ---")
    setup_sqlite()
    setup_duckdb()
    print("--- Setup Complete ---")
