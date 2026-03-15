import csv
import json
import os
import random

random.seed(123)

descriptions = [
    "Customer asked about invoice discrepancy and requested clarification.",
    "Caller reported internet connectivity issues and requested troubleshooting help.",
    "Customer wanted to update account contact information.",
    "Caller asked about subscription cancellation process.",
    "Customer reported delayed payment confirmation.",
    "Caller requested refund status update.",
    "Customer needed help with password reset.",
    "Caller asked about service activation timeline.",
    "Customer reported poor call quality during previous conversation.",
    "Caller requested escalation to senior support."
]

output_dir = "data/telephony_json"
os.makedirs(output_dir, exist_ok=True)

with open("data/generated_csv/calls.csv", "r", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    calls = list(reader)

bad_call_ids = {1005, 1012, 1020}

for row in calls:
    call_id = int(row["call_id"])

    if call_id == 1005:
        continue

    payload = {
        "call_id": call_id,
        "duration_sec": random.randint(30, 1800),
        "short_description": random.choice(descriptions)
    }

    if call_id == 1012:
        payload["duration_sec"] = -10

    if call_id == 1020:
        payload.pop("short_description")

    file_path = os.path.join(output_dir, f"{call_id}.json")
    with open(file_path, "w", encoding="utf-8") as jf:
        json.dump(payload, jf, indent=2)
