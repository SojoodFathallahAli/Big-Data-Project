
import json
from pathlib import Path
from datetime import datetime

BASE_DIR = Path(__file__).resolve().parent.parent

INPUT_FILE = BASE_DIR / "output" / "student_events.jsonl"
REPORT_FILE = BASE_DIR / "output" / "validation_report.txt"

required_fields = [
    "code_module",
    "code_presentation",
    "id_student",
    "id_site",
    "date",
    "sum_click",
    "event_timestamp"
]

total = 0
valid = 0
invalid = 0
errors = []

print("Validating events...")

with open(INPUT_FILE, "r", encoding="utf-8") as file:

    for line_number, line in enumerate(file, start=1):

        total += 1

        try:
            event = json.loads(line)

            # Check required fields
            for field in required_fields:
                if field not in event or event[field] is None:
                    raise ValueError(f"Missing field: {field}")

            # Check data types
            if not isinstance(event["id_student"], int):
                raise ValueError("Invalid student ID")

            if not isinstance(event["id_site"], int):
                raise ValueError("Invalid site ID")

            if not isinstance(event["sum_click"], int):
                raise ValueError("Invalid click count")

            if event["sum_click"] < 0:
                raise ValueError("Negative click count")

            # Check timestamp
            timestamp = event["event_timestamp"]
            datetime.fromisoformat(timestamp.replace("Z", "+00:00"))

            valid += 1

        except Exception as error:
            invalid += 1

            if len(errors) < 20:
                errors.append(
                    f"Line {line_number}: {error}"
                )

# Generate report
report = f"""
========== UNIPULSE VALIDATION REPORT ==========

Total events: {total}
Valid events: {valid}
Invalid events: {invalid}

Validation success rate:
{(valid / total * 100) if total else 0:.2f}%

Errors:
"""

report += "\n".join(errors) if errors else "No errors found."

print(report)

REPORT_FILE.write_text(report, encoding="utf-8")

print("\nReport saved to:", REPORT_FILE)
