import argparse
import sys
import json
import os

from pipeline.orchestration import run_pipeline_on_file

def main():
    parser = argparse.ArgumentParser(description="ETL Pipeline CLI for Video Call Quality Telemetry Ingestion")
    parser.add_argument("--file", required=True, help="Path to the CSV or JSONL file to ingest")
    parser.add_argument("--quarantine-dir", default=None, help="Directory to write quarantined records")
    parser.add_argument("--output-json", default=None, help="Path to write the report as a JSON file")
    
    args = parser.parse_args()
    
    if not os.path.exists(args.file):
        print(f"\033[91mERROR: Input file not found: {args.file}\033[0m")
        sys.exit(1)
        
    print(f"\033[94mStarting ETL ingestion pipeline for: {args.file}...\033[0m")
    
    try:
        report = run_pipeline_on_file(args.file, args.quarantine_dir)
    except Exception as e:
        print(f"\033[91mPipeline failed: {e}\033[0m")
        sys.exit(1)
        
    # Print a beautiful ANSI color report
    print("\n\033[92m==================================================")
    print("           PIPELINE EXECUTION REPORT")
    print("==================================================\033[0m")
    print(f"Run ID:            {report['run_id']}")
    print(f"Timestamp:         {report['timestamp']}")
    print(f"Total Extracted:   {report['filas_extraidas']}")
    print(f"Valid Rows:        \033[92m{report['filas_validas']}\033[0m")
    print(f"Rejected Rows:     \033[91m{report['filas_rechazadas']}\033[0m")
    print(f"Inserted to DB:    \033[92m{report['filas_insertadas']}\033[0m")
    print(f"Duplicates Ignored:\033[93m{report['filas_duplicadas']}\033[0m")
    print(f"Execution Time:    {report['tiempo_total']:.4f} seconds")
    
    # Speed check
    if report['tiempo_total'] > 0:
        speed = report['filas_extraidas'] / report['tiempo_total']
        print(f"Processing Speed:  {speed:.2f} rows/second")
        
    if report['filas_rechazadas_por_tipo_de_error']:
        print("\n\033[91mRejections by Error Type:\033[0m")
        for err_type, count in report['filas_rechazadas_por_tipo_de_error'].items():
            print(f"  - {err_type}: {count}")
            
    print("\033[92m==================================================\033[0m")
    
    if args.output_json:
        with open(args.output_json, 'w', encoding='utf-8') as f:
            json.dump(report, f, indent=2)
        print(f"Report JSON written to: {args.output_json}")

if __name__ == "__main__":
    main()
