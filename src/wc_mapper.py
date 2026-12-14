#!/usr/bin/env python3
import sys
import re

for line in sys.stdin:
    # Normalize to lowercase and extract word tokens.
    for word in re.findall(r"[A-Za-z0-9']+", line.lower()):
        print(f"{word}\t1")