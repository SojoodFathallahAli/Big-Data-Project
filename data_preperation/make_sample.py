import json
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

INPUT_FILE = BASE_DIR / "output" / "student_events.jsonl"
OUTPUT_FILE = BASE_DIR / "output" / "sample_events.jsonl"

STEP = 400

sample = []

with open(INPUT_FILE, "r", encoding="utf-8") as source:
    for line_number, line in enumerate(source):
        if line_number % STEP == 0 and line.strip():
            sample.append(json.loads(line))

sample.sort(key=lambda event: event["event_timestamp"])

with open(OUTPUT_FILE, "w", encoding="utf-8") as destination:
    for event in sample:
        destination.write(json.dumps(event) + "\n")

print("Sample size:", len(sample))
print("First timestamp:", sample[0]["event_timestamp"])
print("Last timestamp:", sample[-1]["event_timestamp"])