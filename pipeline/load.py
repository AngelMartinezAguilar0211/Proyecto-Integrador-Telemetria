import os
from typing import List, Tuple
from app.db import DatabaseManager
from app.models import TelemetryEventModel

def load_events_to_duckdb(events: List[TelemetryEventModel]) -> Tuple[int, int]:
    """
    Inserts a list of validated telemetry events into DuckDB.
    Performs deduplication against existing records in the database.
    Returns a tuple (inserted_count, duplicate_count).
    """
    if not events:
        return 0, 0

    cursor = DatabaseManager.get_duckdb_cursor()
    
    # 1. Deduplicate within the incoming list (in-memory)
    # If the same (room_id, timestamp) occurs multiple times, we keep the last one.
    seen = {}
    duplicates_in_batch = 0
    for e in events:
        # Normalize timestamp to naive datetime for comparison (matching DuckDB storage)
        naive_ts = e.timestamp.replace(tzinfo=None)
        key = (e.room_id, naive_ts)
        if key in seen:
            duplicates_in_batch += 1
        seen[key] = e
        
    unique_batch_events = list(seen.values())

    # 2. Fetch existing records from the database for the rooms present in the batch
    room_ids = list(set(e.room_id for e in unique_batch_events))
    
    # DuckDB: Query existing room_id and timestamp combinations for these rooms
    existing_keys = set()
    if room_ids:
        # Since room_ids could be large, we chunk the query if it exceeds 500 rooms
        chunk_size = 500
        for i in range(0, len(room_ids), chunk_size):
            chunk = room_ids[i:i+chunk_size]
            placeholders = ", ".join(["?"] * len(chunk))
            cursor.execute(
                f"SELECT room_id, timestamp FROM telemetry WHERE room_id IN ({placeholders})",
                chunk
            )
            # Add (room_id, naive_datetime) to the set
            for row in cursor.fetchall():
                existing_keys.add((row[0], row[1]))

    # 3. Filter out events that already exist in the database
    to_insert = []
    duplicate_count = duplicates_in_batch
    
    for e in unique_batch_events:
        naive_ts = e.timestamp.replace(tzinfo=None)
        key = (e.room_id, naive_ts)
        if key in existing_keys:
            duplicate_count += 1
        else:
            to_insert.append(e)

    # 4. Insert valid, non-duplicate events in a transaction
    inserted_count = len(to_insert)
    if to_insert:
        insert_data = [
            (
                e.room_id,
                e.org_id,
                e.timestamp.replace(tzinfo=None),
                e.participant_count,
                e.jitter_ms,
                e.packet_loss_pct,
                e.bitrate_kbps,
                e.connection_state
            )
            for e in to_insert
        ]
        
        cursor.execute("BEGIN TRANSACTION")
        try:
            cursor.executemany("""
                INSERT INTO telemetry (
                    room_id, org_id, timestamp, participant_count, jitter_ms, packet_loss_pct, bitrate_kbps, connection_state
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, insert_data)
            cursor.execute("COMMIT")
        except Exception as e:
            cursor.execute("ROLLBACK")
            raise e

    return inserted_count, duplicate_count
