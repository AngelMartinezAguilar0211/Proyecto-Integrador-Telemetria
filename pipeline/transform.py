import json
import os
from datetime import datetime, timezone
from pydantic import ValidationError
from app.models import TelemetryEventModel

def validate_record(record: dict):
    """
    Validates a telemetry record using Pydantic TelemetryEventModel.
    Collects all validation errors (multi-error support).
    Returns (validated_model_instance, list_of_error_strings).
    """
    if "__malformed_json__" in record:
        return None, ["malformed_json"]

    # Coerce numeric values if they are strings (typical when coming from CSV)
    coerced = dict(record)
    for field, coerce_type in [("participant_count", int), ("bitrate_kbps", int), ("jitter_ms", float), ("packet_loss_pct", float)]:
        if field in coerced and coerced[field] is not None:
            if isinstance(coerced[field], str):
                try:
                    # Strip any surrounding whitespace
                    val_str = coerced[field].strip()
                    if val_str == "":
                        coerced[field] = None
                    else:
                        coerced[field] = coerce_type(val_str)
                except ValueError:
                    # Let Pydantic catch the type mismatch error
                    pass

    try:
        event = TelemetryEventModel(**coerced)
        return event, []
    except ValidationError as e:
        errors = []
        for err in e.errors():
            loc = err["loc"][0] if err["loc"] else "unknown"
            err_type = err["type"]
            errors.append(f"{loc}:{err_type}")
        return None, errors

def quarantine_record(record: dict, errors: list[str], quarantine_dir: str) -> str:
    """
    Appends an invalid record with its errors to the quarantine JSONL file.
    Creates the directory if it does not exist.
    Returns the path to the quarantine file.
    """
    os.makedirs(quarantine_dir, exist_ok=True)
    quarantine_path = os.path.join(quarantine_dir, "quarantine.jsonl")
    
    quarantine_entry = {
        "record": record,
        "errors": errors,
        "quarantined_at": datetime.now(timezone.utc).isoformat()
    }
    
    with open(quarantine_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(quarantine_entry) + "\n")
        
    return quarantine_path
