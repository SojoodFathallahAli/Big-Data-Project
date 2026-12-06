
import json
import time
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

INPUT_FILE = BASE_DIR / "output" / "student_events.jsonl"
OUTPUT_FILE = BASE_DIR / "output" / "simulated_events.jsonl"

# Number of events produced per second
EVENTS_PER_SECOND = 15

# Limit for initial testing
# Set to None to process the entire dataset
MAX_EVENTS = 1000

print("Starting event simulation...")

interval = 1 / EVENTS_PER_SECOND
total_events = 0
start_time = time.time()

with open(INPUT_FILE, "r", encoding="utf-8") as source, \
     open(OUTPUT_FILE, "w", encoding="utf-8") as destination:

    for line in source:

        if MAX_EVENTS is not None and total_events >= MAX_EVENTS:
            break

        event = json.loads(line)

        # Write the simulated event
        destination.write(json.dumps(event) + "\n")
        destination.flush()

        total_events += 1

        if total_events % 100 == 0:
            print(f"Events generated: {total_events}")

        time.sleep(interval)

elapsed = time.time() - start_time

print("\nSimulation completed!")
print("Total events:", total_events)
print("Elapsed time:", round(elapsed, 2), "seconds")
print("Actual rate:", round(total_events / elapsed, 2), "events/second")
print("Output:", OUTPUT_FILE)
