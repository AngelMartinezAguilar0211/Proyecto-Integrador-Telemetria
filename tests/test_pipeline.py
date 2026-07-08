import os
import json
import pytest
from pipeline.orchestration import run_pipeline_on_file
from app.db import DatabaseManager

def test_pipeline_validation_and_quarantine(tmp_path):
    """
    Tests the ETL pipeline extraction, multi-error validation, and quarantine system.
    """
    # Create a mock JSONL file with three lines:
    # 1. Valid line
    # 2. Multi-error line (negative jitter, packet loss > 100)
    # 3. Malformed JSON line
    jsonl_content = (
        '{"room_id": "00000000-0000-0000-0000-000000000001", "org_id": "ORG-01", "timestamp": "2026-04-27T23:50:00", "participant_count": 5, "jitter_ms": 1.2, "packet_loss_pct": 0.0, "bitrate_kbps": 1000, "connection_state": "stable"}\n'
        '{"room_id": "00000000-0000-0000-0000-000000000002", "org_id": "ORG-01", "timestamp": "2026-04-27T23:50:00", "participant_count": 5, "jitter_ms": -10.0, "packet_loss_pct": 105.0, "bitrate_kbps": 1000, "connection_state": "stable"}\n'
        '{"room_id": "00000000-0000-0000-0000-000000000003", "org_id": "ORG-01", "timestamp": "invalid_json\n'
    )
    
    mock_file = tmp_path / "mock_telemetry.jsonl"
    mock_file.write_text(jsonl_content)
    
    quarantine_dir = tmp_path / "quarantine"
    
    # Run pipeline
    report = run_pipeline_on_file(str(mock_file), quarantine_dir=str(quarantine_dir))
    
    # Verify report metrics
    assert report["filas_extraidas"] == 3
    assert report["filas_validas"] == 1
    assert report["filas_rechazadas"] == 2
    assert report["filas_insertadas"] == 1
    
    # Verify error types are correctly tracked
    errors = report["filas_rechazadas_por_tipo_de_error"]
    assert "jitter_ms:greater_than_equal" in errors
    assert "packet_loss_pct:less_than_equal" in errors
    assert "malformed_json" in errors
    
    # Verify quarantine file
    quarantine_file = quarantine_dir / "quarantine.jsonl"
    assert quarantine_file.exists()
    
    with open(quarantine_file, "r") as f:
        quarantine_rows = [json.loads(line) for line in f]
        
    assert len(quarantine_rows) == 2
    
    # Multi-error validation check: row 1 must contain both errors
    multi_err_row = next(r for r in quarantine_rows if "errors" in r and "malformed_json" not in r["errors"])
    assert "jitter_ms:greater_than_equal" in multi_err_row["errors"]
    assert "packet_loss_pct:less_than_equal" in multi_err_row["errors"]
    assert "quarantined_at" in multi_err_row

def test_pipeline_idempotency(tmp_path):
    """
    Verifies that running the pipeline on the same telemetry data is idempotent
    and does not write duplicate entries to the database.
    Ensures the mock room_id complies with length constraints (>= 32 characters).
    """
    jsonl_content = (
        '{"room_id": "00000000-0000-0000-0000-000000000009", "org_id": "ORG-01", "timestamp": "2026-04-27T23:55:00", "participant_count": 5, "jitter_ms": 1.2, "packet_loss_pct": 0.0, "bitrate_kbps": 1000, "connection_state": "stable"}\n'
    )
    
    mock_file = tmp_path / "idempotent_telemetry.jsonl"
    mock_file.write_text(jsonl_content)
    
    quarantine_dir = tmp_path / "quarantine_idem"
    
    # Run pipeline first time - should insert
    report1 = run_pipeline_on_file(str(mock_file), quarantine_dir=str(quarantine_dir))
    assert report1["filas_insertadas"] == 1
    assert report1["filas_duplicadas"] == 0
    
    # Run pipeline second time - should be skipped as duplicate
    report2 = run_pipeline_on_file(str(mock_file), quarantine_dir=str(quarantine_dir))
    assert report2["filas_insertadas"] == 0
    assert report2["filas_duplicadas"] == 1
