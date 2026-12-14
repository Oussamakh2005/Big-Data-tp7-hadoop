import csv
import random
from datetime import datetime, timedelta, timezone

departments = ["Computer Science", "Mathematics", "Physics"]
event_types = ["check-in", "open-course", "library-entry"]
students = [f"S{100 + i}" for i in range(500)]
base_dt = datetime(2026, 11, 10, 7, 30, 0, tzinfo=timezone.utc)

rng = random.Random(42)
rows = []
for event_id in range(1, 12001):
    student_id = rng.choice(students)
    event_type = rng.choices(event_types, weights=[0.75, 0.15, 0.10], k=1)[0]
    department = rng.choice(departments)
    ts = base_dt + timedelta(seconds=rng.randint(0, 7200))
    event_time = ts.strftime("%Y-%m-%dT%H:%M:%SZ")
    rows.append([event_id, student_id, event_type, department, event_time])

with open("data/campus_events_large.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["event_id", "student_id", "event_type", "department", "event_time"])
    writer.writerows(rows)

print("Wrote 12,000 rows to data/campus_events_large.csv")