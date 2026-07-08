import os
import time
import uuid
from datetime import datetime, timezone
from pipeline.extract import extract_csv, extract_jsonl
from pipeline.transform import validate_record, quarantine_record
from pipeline.load import load_events_to_duckdb

def run_pipeline_on_file(file_path: str, quarantine_dir: str = None, tenant_org_id: str = None) -> dict:
    """
    Orchestrates the E-T-L pipeline on a given file (CSV or JSONL).
    Runs validation in a streaming, memory-efficient manner.
    Enforces pipeline invariants and tenant isolation boundaries at runtime.
    """
    start_time = time.perf_counter()
    
    if quarantine_dir is None:
        # Default to the same directory as the database files
        quarantine_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data", "quarantine"))
        
    # Detect file type
    _, ext = os.path.splitext(file_path.lower())
    if ext == ".csv":
        extractor = extract_csv(file_path)
    elif ext in [".jsonl", ".json"]:
        extractor = extract_jsonl(file_path)
    else:
        raise ValueError(f"Unsupported file extension: {ext}. Only .csv and .jsonl are supported.")

    report = {
        "run_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "filas_extraidas": 0,
        "filas_validas": 0,
        "filas_rechazadas": 0,
        "filas_rechazadas_por_tipo_de_error": {},
        "filas_insertadas": 0,
        "filas_duplicadas": 0,
        "tiempo_total": 0.0
    }

    valid_batch = []
    batch_size = 10000

    for raw_record in extractor:
        report["filas_extraidas"] += 1
        
        event, errors = validate_record(raw_record)
        
        # Enforce tenant isolation check at ingestion boundaries
        if not errors and tenant_org_id and event.org_id != tenant_org_id:
            errors = ["org_id_mismatch"]
            event = None
            
        if errors:
            report["filas_rechazadas"] += 1
            # Track error types
            for err in errors:
                report["filas_rechazadas_por_tipo_de_error"][err] = \
                    report["filas_rechazadas_por_tipo_de_error"].get(err, 0) + 1
            
            # Quarantine the invalid/unauthorized record
            quarantine_record(raw_record, errors, quarantine_dir)
        else:
            report["filas_validas"] += 1
            valid_batch.append(event)
            
            # Load batch when it reaches threshold
            if len(valid_batch) >= batch_size:
                inserted, duplicates = load_events_to_duckdb(valid_batch)
                report["filas_insertadas"] += inserted
                report["filas_duplicadas"] += duplicates
                valid_batch.clear()

    # Load any remaining records
    if valid_batch:
        inserted, duplicates = load_events_to_duckdb(valid_batch)
        report["filas_insertadas"] += inserted
        report["filas_duplicadas"] += duplicates
        valid_batch.clear()

    # Enforce Pipeline Invariants at runtime in production
    assert report["filas_validas"] + report["filas_rechazadas"] == report["filas_extraidas"], \
        f"Pipeline invariant broken: valid ({report['filas_validas']}) + rejected ({report['filas_rechazadas']}) != extracted ({report['filas_extraidas']})"
        
    assert report["filas_insertadas"] + report["filas_duplicadas"] == report["filas_validas"], \
        f"Pipeline invariant broken: inserted ({report['filas_insertadas']}) + duplicates ({report['filas_duplicadas']}) != valid ({report['filas_validas']})"

    report["tiempo_total"] = float(time.perf_counter() - start_time)
    return report
