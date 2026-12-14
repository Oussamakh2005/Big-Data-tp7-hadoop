# TP07: Distributed Data Processing with Apache Hadoop MapReduce

**Environment:** Apache Hadoop 3.5.0 (Pseudo-Distributed Mode on Ubuntu WSL2)  
**User / HDFS Base Directory:** `father` (`/user/father/tp07`)  
**Language:** Python 3 via Hadoop Streaming (`hadoop-streaming-3.5.0.jar`)

---

## 1. Repository Structure

```text
tp07/
├── README.md                     # Full lab documentation, results, concept explanations & Q&A
├── data/
│   ├── wordcount.txt             # Small text dataset for Task 2 WordCount
│   └── campus_events.csv         # 12-record campus activity CSV dataset for Tasks 3–4
├── src/
│   ├── wc_mapper.py              # Task 2: Tokenizes words and emits (word, 1)
│   ├── wc_reducer.py             # Task 2: Sums word counts per sorted key
│   ├── campus_mapper.py          # Task 3A / Task 4: Filters check-ins and emits (department, 1)
│   ├── campus_reducer.py         # Task 3A–B / Task 4: Sums integer values per key (also used as Combiner)
│   ├── event_type_mapper.py      # Task 3B: Emits (event_type, 1) for all valid events
│   ├── late_checkin_mapper.py    # Task 3C / Task 4C: Filters check-ins strictly after 08:15:00 UTC
│   └── identity_reducer.py       # Task 3C: Passes sorted mapper output unchanged
├── output/                       # Small representative job outputs saved from HDFS
└── screenshots/                  # Terminal & UI screenshots for Tasks 2, 3, 4, and 5
```

> **Note on Large Generated Datasets:** The 12,000-row synthetic CSV (`campus_events_large.csv`, `653,799` bytes) and large output directories used in Experiment D are excluded from version control to keep the repository lightweight.

---

## 2. How to Reproduce the Pipeline

### Step 1: Verify Hadoop Services & Prepare HDFS Directories
```bash
jps
# Expected daemons: NameNode, DataNode, SecondaryNameNode, ResourceManager, NodeManager

hdfs dfs -mkdir -p /user/$USER/tp07/input
hdfs dfs -mkdir -p /user/$USER/tp07/reference
hdfs dfs -put -f data/wordcount.txt /user/$USER/tp07/input/
hdfs dfs -put -f data/campus_events.csv /user/$USER/tp07/input/
```

### Step 2: Set the Hadoop Streaming JAR Path
```bash
export STREAMING_JAR="/usr/local/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar"
chmod +x src/*.py
```

### Step 3: Run Task 2 (WordCount)
```bash
hadoop jar "$STREAMING_JAR" \
  -files src/wc_mapper.py,src/wc_reducer.py \
  -mapper "python3 wc_mapper.py" \
  -reducer "python3 wc_reducer.py" \
  -input /user/$USER/tp07/input/wordcount.txt \
  -output /user/$USER/tp07/wordcount-output

hdfs dfs -cat /user/$USER/tp07/wordcount-output/part-*
```

### Step 4: Run Task 3 (Campus Event Analytics — Objectives A, B, and C)
```bash
# Objective A: Check-ins by department
hadoop jar "$STREAMING_JAR" \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/department-counts

# Objective B: All events by event_type
hadoop jar "$STREAMING_JAR" \
  -files src/event_type_mapper.py,src/campus_reducer.py \
  -mapper "python3 event_type_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/event-type-counts

# Objective C: Check-ins strictly after 08:15:00 UTC
hadoop jar "$STREAMING_JAR" \
  -files src/late_checkin_mapper.py,src/identity_reducer.py \
  -mapper "python3 late_checkin_mapper.py" \
  -reducer "python3 identity_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/late-checkins
```

---

## 3. Core Concepts for Work Discussion

Understanding these architectural concepts will prepare you to explain *how* and *why* Hadoop executes jobs the way it does:

1. **HDFS vs. Local Filesystem & Data Locality:**
   * HDFS splits large files into fixed-size blocks (default `128 MB`) and replicates them across DataNodes.
   * Instead of moving massive datasets to a central compute server, YARN schedules **Map tasks** on the exact nodes holding those HDFS blocks (**Data Locality**—seen in our counters as `Data-local map tasks=2`).
2. **InputSplits vs. HDFS Blocks:**
   * An **HDFS block** is a physical storage unit on disk; an **InputSplit** is a logical view of data processed by a single Mapper.
   * `TextInputFormat` respects line boundaries: if a record crosses a block boundary, the split logically extends to the end of that line so no CSV row or sentence is cut in half.
3. **Hadoop Streaming Architecture (`stdin` / `stdout`):**
   * Hadoop MapReduce is written in Java, but **Hadoop Streaming** lets us write mappers and reducers in Python.
   * Hadoop spawns the Python scripts as subprocesses, feeds input lines to `stdin`, reads `key\tvalue` lines from `stdout`, and uses Java's framework to handle partitioning, shuffling, and sorting in between.
4. **The Map → Shuffle & Sort → Reduce Pipeline:**
   * **Map Phase:** Transforms raw input records into intermediate `(key, value)` pairs in parallel.
   * **Partitioning:** By default (`HashPartitioner`), Hadoop computes $\text{hash}(\text{key}) \bmod R$ (where $R$ is the number of reducers) so all identical keys always route to the exact same reducer.
   * **Shuffle & Sort:** Intermediate outputs are spilled to local disk, sorted lexicographically by key, fetched across the network by reducers (Shuffle), and merge-sorted so each reducer receives keys in strictly sorted order with all values for a key grouped together.
   * **Reduce Phase:** Iterates over sorted `(key, value)` streams and aggregates each group into final HDFS `part-*` files.
5. **Combiner (Mini-Reducer):**
   * Runs locally on a Mapper's output buffer before data is written/shuffled across the network.
   * **Critical Constraint:** A combiner must be **associative** and **commutative**, and its output type must match its input type—because Hadoop guarantees it may run $0$, $1$, or multiple times. Summation (`SUM`) works; `AVERAGE` directly on partial averages fails (unless emitting `(sum, count)` pairs).
6. **Immutability of HDFS Output Directories:**
   * Hadoop refuses to launch a job if the `-output` directory already exists (`FileAlreadyExistsException`) to prevent accidental data loss in batch pipelines.

---

## 4. Experimental Results & Answers to Lab Questions

### Task 2: WordCount Results & Discussion
* **Execution Counters (`job_1796141306920_0001`):**
  * `Input split bytes = 220` | `Bytes Read = 275` | `Launched map tasks = 2` (`Data-local map tasks = 2`) | `Launched reduce tasks = 1`
  * `Map input records = 1` | `Map output records = 27` | `Reduce input groups = 21` | `Reduce output records = 21`
* **Why is `wordcount.txt` sorted alphabetically in the output?**
  * Hadoop's Shuffle & Sort phase automatically sorts all intermediate keys lexicographically before passing them to the reducer, which is why the reducer only needs to track `current_word` sequentially without keeping a global hash map in memory.

---

### Task 3: Campus Event Analytics Results
* **Objective A (`department-counts` — `check-in` events only):**
  ```text
  Computer Science	3
  Mathematics	3
  Physics	3
  ```
* **Objective B (`event-type-counts` — all valid events):**
  ```text
  check-in	9
  library-entry	1
  open-course	2
  ```
* **Objective C (`late-checkins` — `check-in` strictly after `08:15:00Z`):**
  ```text
  S204	Mathematics	2026-11-10T08:20:00Z
  S204	Mathematics	2026-11-10T08:30:00Z
  S204	Mathematics	2026-11-10T08:40:00Z
  S411	Computer Science	2026-11-10T08:22:00Z
  ```
  *Note:* Event 3 (`08:05:00Z`, `open-course`) and Event 10 (`09:15:00Z`, `open-course`) are excluded because they are not `check-in` events; Events 1, 4, 7, 9, and 11 are excluded because their timestamps are $\le \text{08:15:00Z}$.

---

### Task 4: Shuffle, Sort, Combiner, and Reducers (Experiments A–D)

#### Experiment A: One Reducer vs. Two Reducers (`-D mapreduce.job.reduces=2`)
* **Observed Output Files in `/user/father/tp07/department-counts-r2`:**
  * `part-00000` (`29` bytes):
    ```text
    Computer Science	3
    Physics	3
    ```
  * `part-00001` (`14` bytes):
    ```text
    Mathematics	3
    ```
  *(Note: Hadoop Streaming names reducer outputs `part-00000`, `part-00001`, etc., while native Java MapReduce uses `part-r-00000`.)*
* **Answers to Questions:**
  1. **How many output files were produced?** Two data files (`part-00000` and `part-00001`) plus the zero-byte `_SUCCESS` marker.
  2. **How were keys distributed across the files?** `HashPartitioner` hashed each department string modulo `2`: `"Computer Science"` and `"Physics"` mapped to partition `0` (`part-00000`), while `"Mathematics"` mapped to partition `1` (`part-00001`). Within each file, keys remain sorted alphabetically.
  3. **Are the aggregated counts identical?** Yes—combining both partitions yields `Computer Science: 3`, `Mathematics: 3`, and `Physics: 3`, identical to the 1-reducer run.

#### Experiment B: Adding a Combiner (`-combiner "python3 campus_reducer.py"`)
* **Observed Counters:**
  * `Map input records = 13` (12 data rows + 1 header row)
  * `Map output records = 9` (`Map output bytes = 129`)
  * `Combine input records = 9` $\rightarrow$ `Combine output records = 6`
  * `Reduce input records = 6` (`Reduce shuffle bytes = 110`) $\rightarrow$ `Reduce input groups = 3` $\rightarrow$ `Reduce output records = 3`
* **Answers to Questions:**
  1. **How did the Combiner change record counts?** Without a combiner, all `9` mapper output records (`129` bytes) would be shuffled to the reducer. With the combiner, local pre-aggregation on the 2 mappers collapsed those `9` records into `6` partial sums (`110` shuffle bytes), reducing network/shuffle transfer by `33.3%` in record count while producing the exact same final output.
  2. **Why is a Combiner only an optimization (not guaranteed to run)?** Hadoop decides dynamically whether to invoke the combiner based on memory spill thresholds. Therefore, a job's correctness must never depend on the combiner running, and the combiner's input and output `(key, value)` schemas must be identical to the mapper's output.
  3. **Why can't you compute an average directly with a Combiner?** Because averaging is **not associative**: $\text{avg}(\text{avg}(10, 20), 90) = \text{avg}(15, 90) = 52.5 \neq \frac{10 + 20 + 90}{3} = 40$. To use a combiner for averages, the mapper/combiner must emit `(sum, count)` pairs and let the reducer compute $\frac{\sum \text{sum}}{\sum \text{count}}$ at the very end.

#### Experiment C: Map-Only Job (`-D mapreduce.job.reduces=0`)
* **Observed Counters & Output (`/user/father/tp07/late-checkins-maponly`):**
  * `Map input records = 13` | `Map output records = 4` | `Spilled Records = 0` | `Merged Map outputs = 0` | `CPU time spent = 2040 ms`
  * Output files: `part-00000` (`38` bytes) and `part-00001` (`119` bytes)—one file per mapper split.
  * Output order: `S204 (08:40)`, `S204 (08:20)`, `S411 (08:22)`, `S204 (08:30)`.
* **Answers to Questions:**
  1. **What changed when reducers were set to `0`?** Hadoop skipped the entire Shuffle, Sort, and Reduce phases (`Spilled Records = 0`, `Merged Map outputs = 0`). Each mapper wrote its filtered records directly to HDFS, lowering CPU time (`2040 ms` vs. `3090 ms`).
  2. **Why is the output no longer globally sorted?** Because global sorting happens during the Shuffle & Sort phase between mappers and reducers. Without reducers, records remain in their original split/scan order across separate `part-*` files.
  3. **When is a Map-Only job ideal?** Embarrassingly parallel tasks that require no cross-record grouping or global ordering—such as row filtering, format conversion (CSV to JSON/Parquet), data cleaning, or field projection.

#### Experiment D: Scaling Input to 12,000 Rows (`campus_events_large.csv`)
* **Metrics Recorded:**
  * **Input Size (`Bytes Read`):** `653,799` bytes (~`638.5 KB`, `12,000` data rows + `1` header)
  * **Elapsed Wall-Clock Time (`time`):** `21.515s` (`user: 6.408s`, `sys: 0.582s`)
  * **Aggregated Counts:**
    ```text
    Computer Science	2957
    Mathematics	3031
    Physics	3007
    ```
    *(Total `check-in` rows = `8,995`, matching the `75%` sampling weight across `12,000` rows.)*
* **Key Scalability Observation:**
  * Increasing the dataset **1,000×** (from `12` rows to `12,000` rows) barely changed total job runtime (~`17–21s`). In Hadoop MapReduce, small-to-medium jobs are dominated by **fixed YARN container startup and JVM initialization overhead** (~15–18 seconds), whereas actual Python record processing takes only fractions of a second. Hadoop's throughput advantage shines when datasets scale to gigabytes or terabytes across multi-node clusters.

---

### Task 5: Job Monitoring & Troubleshooting Log

During lab execution, three real infrastructure/configuration issues were diagnosed and resolved:

| # | Symptom / Error Message | Root Cause | Resolution |
|---|---|---|---|
| 1 | `ClassNotFoundException: org.apache.hadoop.mapreduce.v2.app.MRAppMaster` and `NoClassDefFoundError: org/apache/hadoop/yarn/util/Clock` | YARN container launch environments did not have `HADOOP_MAPRED_HOME` set, and `mapreduce.application.classpath` lacked the `common` and `yarn` JAR directories. | Added `yarn.app.mapreduce.am.env`, `mapreduce.map.env`, `mapreduce.reduce.env` (`HADOOP_MAPRED_HOME=/usr/local/hadoop`) and appended `$HADOOP_MAPRED_HOME/share/hadoop/common/*` and `yarn/*` to `mapreduce.application.classpath` in `mapred-site.xml`. |
| 2 | `WstxParsingException: Illegal processing instruction target ("xml")` at `[row,col]: [2,5]` in `mapred-site.xml` | A leading blank line preceded `<?xml version="1.0"?>`, violating the XML specification that requires the XML declaration on line 1, column 1. | Rewrote `mapred-site.xml` starting cleanly on byte 1 with `<?xml version="1.0"?>` and restarted ResourceManager and NodeManager via `yarn --daemon start`. |
| 3 | `PipeMapRed.waitOutputThreads(): subprocess failed with code 1` | A mapper script had a formatting/path mismatch when executed inside the container working directory. | Tested `python3 src/campus_mapper.py < data/campus_events.csv` locally to verify exit code `0`, ensured LF line endings and `+x` permissions, and resubmitted the job cleanly. |