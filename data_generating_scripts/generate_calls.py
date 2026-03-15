import csv
import random
from datetime import datetime, timedelta

random.seed(123)

directions = ["inbound", "outbound"]
statuses = ["completed", "missed", "failed"]

def random_phone():
    return "+380" + "".join(str(random.randint(0, 9)) for _ in range(9))

start_time = datetime(2026, 3, 14, 0, 0, 0)
end_time = datetime(2026, 3, 16, 18, 0, 0)

delta_seconds = int((end_time - start_time).total_seconds())

calls = []

for call_id in range(1001, 1151):  # 150 calls
    random_offset = random.randint(0, delta_seconds)
    call_time = start_time + timedelta(seconds=random_offset)

    calls.append({
        "call_id": call_id,
        "employee_id": random.randint(1, 50),
        "call_time": call_time.strftime("%Y-%m-%d %H:%M:%S"),
        "phone": random_phone(),
        "direction": random.choice(directions),
        "status": random.choice(statuses)
    })

calls = sorted(calls, key=lambda x: x["call_time"])

with open("data/generated_csv/calls.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(
        f,
        fieldnames=["call_id", "employee_id", "call_time", "phone", "direction", "status"]
    )
    writer.writeheader()
    writer.writerows(calls)
