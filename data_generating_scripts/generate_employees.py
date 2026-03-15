import csv
import random
from datetime import datetime, timedelta

random.seed(123)

first_names = [
    "Olivia", "Emma", "Ava", "Sophia", "Mia", "Amelia", "Isabella", "Charlotte",
    "James", "Liam", "Noah", "William", "Benjamin", "Lucas", "Henry", "Alexander"
]

last_names = [
    "Smith", "Johnson", "Brown", "Taylor", "Anderson", "Thomas", "Jackson",
    "White", "Harris", "Martin", "Thompson", "Garcia", "Clark", "Lewis"
]

teams = ["Billing", "Technical Support", "Customer Care", "Retention", "Escalations"]
roles = ["Support Agent", "Senior Support Agent", "Team Lead", "QA Specialist"]

def random_hire_date():
    start_date = datetime(2021, 1, 1)
    end_date = datetime(2025, 1, 1)
    delta = end_date - start_date
    random_days = random.randint(0, delta.days)
    return (start_date + timedelta(days=random_days)).date().isoformat()

employees = []

for employee_id in range(1, 51):
    full_name = f"{random.choice(first_names)} {random.choice(last_names)}"
    employees.append({
        "employee_id": employee_id,
        "full_name": full_name,
        "team": random.choice(teams),
        "role": random.choice(roles),
        "hire_date": random_hire_date()
    })

with open("data/generated_csv/employees.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(
        f,
        fieldnames=["employee_id", "full_name", "team", "role", "hire_date"]
    )
    writer.writeheader()
    writer.writerows(employees)
