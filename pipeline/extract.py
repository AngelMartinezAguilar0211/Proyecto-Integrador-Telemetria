import csv
import json

def extract_jsonl(file_path: str):
    """
    Memory-efficient generator to extract records from a JSONL file.
    """
    with open(file_path, 'r', encoding='utf-8') as f:
        for line in f:
            clean_line = line.strip()
            if clean_line:
                try:
                    yield json.loads(clean_line)
                except json.JSONDecodeError as e:
                    # Return malformed lines as a dict with error metadata
                    yield {"__malformed_json__": clean_line, "__error__": str(e)}

def extract_csv(file_path: str):
    """
    Memory-efficient generator to extract records from a CSV file.
    """
    with open(file_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            yield dict(row)
