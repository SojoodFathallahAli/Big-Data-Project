
import pandas as pd
import json
from pathlib import Path
from datetime import datetime, timedelta, timezone

# Project directories
BASE_DIR = Path(__file__).resolve().parent.parent

INPUT_FILE = BASE_DIR / "data" / "processed" / "cleaned_studentVle.csv"
OUTPUT_FILE = BASE_DIR / "output" / "student_events.jsonl"

OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

# Simulated reference date
BASE_DATE = datetime(2025, 1, 1, tzinfo=timezone.utc)

# Process large datasets in chunks
CHUNK_SIZE = 100000

print("Generating JSON events...")

total_events = 0

with open(OUTPUT_FILE, "w", encoding="utf-8") as output:

    for chunk in pd.read_csv(INPUT_FILE, chunksize=CHUNK_SIZE):

        for record in chunk.to_dict(orient="records"):

            # Convert relative course day into a simulated timestamp
            event_time = BASE_DATE + timedelta(days=int(record["date"]))

            event = {
                "code_module": record["code_module"],
                "code_presentation": record["code_presentation"],
                "id_student": int(record["id_student"]),
                "id_site": int(record["id_site"]),
                "date": int(record["date"]),
                "sum_click": int(record["sum_click"]),
                "event_timestamp": event_time.isoformat().replace("+00:00", "Z")
            }

            # Write one JSON object per line
            output.write(json.dumps(event) + "\n")

            total_events += 1

        print(f"Generated {total_events:,} events")

print("\nJSON generation completed!")
print("Total events:", total_events)
print("Output file:", OUTPUT_FILE)
