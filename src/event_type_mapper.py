#!/usr/bin/env python3
import sys
import csv

reader = csv.reader(sys.stdin)
for row in reader:
    if not row or row[0] == "event_id":
        continue
    if len(row) != 5:
        continue
    event_id, student_id, event_type, department, event_time = row
    if event_type.strip():
        print(f"{event_type.strip()}\t1")