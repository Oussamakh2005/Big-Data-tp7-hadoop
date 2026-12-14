#!/usr/bin/env python3
import sys
import csv
from datetime import datetime, time

reader = csv.reader(sys.stdin)
for row in reader:
    if not row or row[0].strip() == "event_id" or len(row) != 5:
        continue
    event_id, student_id, event_type, department, event_time = row
    if event_type.strip() != "check-in":
        continue
    ts = datetime.fromisoformat(event_time.strip().replace("Z", "+00:00"))
    if ts.time().replace(tzinfo=None) > time(8, 15):
        print(f"{student_id.strip()}\t{department.strip()}\t{event_time.strip()}")