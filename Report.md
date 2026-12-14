# Lab Report — TP07: Practical Data Processing with Apache Hadoop MapReduce

## 1. HDFS, YARN, and MapReduce Differences

- **HDFS (Hadoop Distributed File System)** is the **storage layer**: it splits large files into blocks (default 128 MB), replicates them across DataNodes for fault tolerance, and tracks file metadata via the NameNode.
- **YARN (Yet Another Resource Negotiator)** is the **resource management and scheduling layer**: the `ResourceManager` allocates cluster resources (memory/vCPU containers) across applications, and `NodeManager` instances launch and monitor containers on worker nodes.
- **MapReduce** is the **distributed batch computation framework**: it expresses jobs as `map` and `reduce` phases coordinated by an ApplicationMaster (`MRAppMaster`), reading from and writing results back to HDFS via YARN-allocated containers.

---

## 2. End-to-End Data Flow (HDFS Input to MapReduce Output)

1. **Client & Job Submission**: You submit the job (`hadoop jar ... -input ... -output ...`); the client verifies the input exists and the output path does not, computes input splits, uploads job resources/scripts (`-files`) to HDFS staging, and requests an application from YARN's `ResourceManager`.
2. **ApplicationMaster & Map Containers**: YARN launches `MRAppMaster`, which requests containers for map tasks. Each map task reads its input split from HDFS, streams lines/records through `stdin` to the mapper script (`wc_mapper.py`, `campus_mapper.py`, etc.), and collects `key\tvalue` pairs from `stdout`.
3. **Map Spill, Partition, Sort & Shuffle**: Map outputs are buffered in memory, partitioned by key, sorted, and spilled to local disk (optionally pre-aggregated by a Combiner). Reducer tasks fetch their assigned partitions over HTTP/shuffle.
4. **Reduce & Final HDFS Write**: Each reducer merges sorted inputs so all values for a given key arrive consecutively, streams them to the reducer script (`wc_reducer.py`, etc.), and writes final `part-*` files plus `_SUCCESS` into the output directory in HDFS.

---

## 3. Streaming Mapper Input Types & WordCount Intermediate Pairs

- **Mapper Input Key and Value Types**: In Hadoop Streaming with `TextInputFormat` (default for text/CSV files), each record passed to the mapper has a byte offset (`LongWritable`) as the **key** and one line of text (`Text`) as the **value**. In Python Streaming scripts reading `sys.stdin`, you receive each line as a string (`str`), where the raw byte offset is not explicitly printed on `stdin` unless configured otherwise.
- **WordCount Intermediate Key-Value Pairs**: `wc_mapper.py` normalizes text to lowercase, tokenizes words (`[A-Za-z0-9']+`), and emits `<word>\t1` for each token—for example, `data\t1`, `hadoop\t1`, and `mapreduce\t1`.

---

## 4. Shuffle and Sort, and Why Same-Key Values Must Reach One Reducer

- **Shuffle and Sort**: **Shuffle** transfers partitioned map outputs from mapper nodes to reducer nodes; **Sort** orders intermediate records by key (and groups values by key) before feeding them to the reducer.
- **Why All Values for a Key Must Reach the Same Reducer**: Reducers aggregate or fold values per key independently. If records for `"data"` or `"Computer Science"` were split across two reducers without a second aggregation pass, each reducer would emit a partial count (`2` and `1` instead of `3`), producing incorrect final results.

---

## 5. Role of a Partitioner & Splitting One Key Across Multiple Reducers

- **Role of a Partitioner**: Given a record's key (and optionally value) and the number of reducers $R$, the partitioner determines which reducer partition (`0` to $R-1$) receives that key. Hadoop's default `HashPartitioner` hashes the key (`(key.hashCode() & Integer.MAX_VALUE) % numReduceTasks`).
- **What Goes Wrong if a Custom Partitioner Sends One Key to Multiple Reducers**: If the same key is routed to more than one reducer, aggregation becomes fragmented across multiple output files (partial counts/totals instead of a single merged total per key), breaking the MapReduce contract that a single reducer sees all values for a given key.

---

## 6. Combiner Network Savings & Mathematical Safety Conditions

- **Why a Combiner Reduces Network Traffic**: A combiner runs locally on mapper output before or during shuffle to aggregate values for the same key within a map task (for example, turning five `Computer Science\t1` records into `Computer Science\t5`). Fewer records and smaller payloads cross the network during shuffle—as seen in Experiment B (`Map output records=9` -> `Combine output records=6`, `Reduce input records=6`)[cite: 2].
- **Mathematical Conditions for Safety**: The combining operation must be **associative** ($(a \oplus b) \oplus c = a \oplus (b \oplus c)$) and **commutative** ($a \oplus b = b \oplus a$), and its input/output types must match the reducer's expected input types (or be compatible). Addition (`sum`/`count`), `min`, and `max` are safe; taking an arithmetic mean directly (`avg([10, 20]) = 15` and `avg([15, 30]) = 22.5` vs. true average `20`) is **not** associative unless you emit `(sum, count)` pairs.

---

## 7. Comparison: 1 Reducer vs. 2 Reducers vs. Map-Only (`reduces=0`)

| Aspect | 1 Reducer (Default) | 2 Reducers (`-D mapreduce.job.reduces=2`) | Map-Only (`-D mapreduce.job.reduces=0`) |
| :--- | :--- | :--- | :--- |
| **Output Files** | Single reducer output part file (`part-00000`) + `_SUCCESS` | Multiple reducer part files (`part-00000`, `part-00001`) + `_SUCCESS`[cite: 1] | Mapper output part files (`part-00000`, `part-00001`) + `_SUCCESS`; no reduce phase[cite: 3] |
| **Shuffle & Grouping** | Full partition, sort, and group into 1 stream | Partitioned across 2 reducers; each sorts its own keys | No shuffle/merge/sort grouping (`Spilled Records=0`, `Merged Map outputs=0` in Exp. C)[cite: 3] |
| **Observed Behavior** | All keys consolidated in one output | Keys split across partitions (`Computer Science 3`, `Physics 3` in `part-00000`; `Mathematics 3` in `part-00001`)[cite: 1] | Filtered late check-ins (`S204`, `S411` after `08:15:00Z`) written directly without aggregation[cite: 3] |
| **Best Fit** | Small outputs or when a single sorted output file is convenient | Higher parallelism and larger keyspaces/output volumes | Filtering, projection, parsing, or format conversion without grouping |

---

## 8. Why Hadoop Rejects an Existing Output Directory

Hadoop rejects a job if the target `-output` directory already exists in HDFS to **prevent accidental data loss and race conditions**: multiple jobs or retries writing to the same directory could overwrite or interleave partial `part-*` files, leaving corrupted or inconsistent results.

---

## 9. Input Splits vs. Mapper Tasks & One Mapper Per File

- **Relationship Between Input Splits and Mapper Tasks**: By default (`FileInputFormat`), each logical **input split** maps to **one mapper task**. Split size is governed by block size (`dfs.blocksize`) and split min/max parameters (`mapreduce.input.fileinputformat.split.minsize` / `maxsize`).
- **Is One Mapper Always Created for Each File?**: **No.** A single large file spanning multiple HDFS blocks/splits can produce **multiple mappers** (for instance, 1 input file produced 2 splits and 2 mappers in your runs). Conversely, many tiny files or non-splittable formats/compression can result in a different mapping pattern, and speculative execution or task retries can launch extra attempts.

---

## 10. TP06 Spark Structured Streaming vs. TP07 Hadoop MapReduce Batch

| Dimension | TP06: Spark Structured Streaming | TP07: Hadoop MapReduce Batch |
| :--- | :--- | :--- |
| **Processing Model** | Continuous / micro-batch incremental query engine over a unified DataFrame/Dataset API | Disk-backed multi-stage batch (`Map -> Shuffle/Sort -> Reduce`) |
| **Input Source** | Unbounded streaming sources (e.g., Kafka, socket, rate, streaming files) | Bounded datasets stored in HDFS (`wordcount.txt`, `campus_events.csv`, `campus_events_large.csv`) |
| **Latency** | Sub-second to seconds (continuous or short micro-batches) | Seconds to tens of seconds even on small datasets (`~21.5s` for 12,000 rows in Exp. D) due to job/container startup[cite: 4] |
| **State** | Built-in stateful operators (aggregations, watermarks, deduplication, stateful joins) checkpointed across triggers | Stateless mappers/reducers per record or per key group; multi-step state requires chaining jobs or external stores |
| **Use Cases** | Real-time alerts, live dashboards, continuous monitoring | Offline ETL, periodic/nightly aggregations, large-scale historical batch analytics |

---

## 11. Choosing Between Them for (a) Continuous Campus Alerts and (b) Nightly Large Historical Analysis

- **(a) Continuous Campus Alerts — Spark Structured Streaming**: Continuous alerts require low latency, ongoing event ingestion, and stateful tracking (such as sliding/tumbling time windows or late-event watermarks). MapReduce's per-job startup overhead and batch orientation make it poorly suited for low-latency continuous alerting.
- **(b) Nightly Analysis of a Very Large Historical Dataset — Hadoop MapReduce (or batch distributed processing)**: A nightly job processes a bounded historical snapshot where a batch window is acceptable. MapReduce is designed for high-throughput, fault-tolerant sequential/block scans over large HDFS datasets with predictable disk-backed execution.

---

## 12. Two Problems Encountered, Diagnosis Evidence, and Solutions

### Problem 1: YARN ApplicationMaster `NoClassDefFoundError` (`org/apache/hadoop/yarn/util/Clock`)
- **Evidence**: The streaming job failed twice in the AM container (`Exit code: 1`) with `Error: Unable to initialize main class org.apache.hadoop.mapreduce.v2.app.MRAppMaster` caused by `java.lang.NoClassDefFoundError: org/apache/hadoop/yarn/util/Clock`.
- **Solution**: Updated `/usr/local/hadoop/etc/hadoop/mapred-site.xml` so `mapreduce.application.classpath` included `common`, `yarn`, and `mapreduce` paths and set `HADOOP_MAPRED_HOME=/usr/local/hadoop` under `yarn.app.mapreduce.am.env`, `mapreduce.map.env`, and `mapreduce.reduce.env`, then restarted YARN daemons.

### Problem 2: XML Parsing Failure in `mapred-site.xml` (`WstxParsingException`)
- **Evidence**: Running `yarn node -list` failed with `error parsing conf mapred-site.xml` and `com.ctc.wstx.exc.WstxParsingException: Illegal processing instruction target ("xml"); xml (case insensitive) is reserved by the specs` at `[row,col,system-id]: [2,5,"file:/usr/local/hadoop/etc/hadoop/mapred-site.xml"]`.
- **Solution**: Inspected the file header, found leading content/blank line before `<?xml version="1.0"?>`, rewrote `mapred-site.xml` starting cleanly on line 1 with `<?xml version="1.0"?>`, and restarted YARN before re-running the jobs.